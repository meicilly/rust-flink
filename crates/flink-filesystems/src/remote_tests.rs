//! Scripted loopback endpoints record the actual HTTP requests, including
//! framing, credentials and binary bodies. No external service is required.
use super::*;
use rh_common_error::ErrorCode;
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    thread::{self, JoinHandle},
    time::Duration,
};
use WriteMode::{NoOverwrite, Overwrite};

struct Recorded {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl Recorded {
    fn check(&self, method: &str, target: &str) {
        assert_eq!(
            (self.method.as_str(), self.target.as_str()),
            (method, target)
        );
    }

    fn check_s3(&self) {
        let auth = &self.headers["authorization"];
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=access/"));
        assert!(auth.contains("/us-east-1/s3/aws4_request, SignedHeaders="));
        assert!(auth.contains("x-amz-security-token"));
        assert_eq!(auth.split_once("Signature=").unwrap().1.len(), 64);
        assert_eq!(self.headers["x-amz-date"].len(), 16);
        assert_eq!(self.headers["x-amz-security-token"], "session");
        assert_eq!(
            self.headers["x-amz-content-sha256"],
            crypto::hex(&crypto::sha256(&self.body))
        );
    }
}

struct Server {
    addr: SocketAddr,
    expected: usize,
    worker: Option<JoinHandle<Vec<Recorded>>>,
}

impl Server {
    fn new(replies: Vec<Vec<u8>>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let expected = replies.len();
        let worker = thread::spawn(move || {
            let mut requests = Vec::new();
            for reply in replies {
                let (socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut reader = BufReader::new(socket);
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap() == 0 {
                    break;
                }
                let mut parts = line.split_whitespace();
                let method = parts.next().unwrap().to_owned();
                let target = parts.next().unwrap().to_owned();
                assert_eq!(parts.next(), Some("HTTP/1.1"));
                let mut headers = BTreeMap::new();
                loop {
                    line.clear();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" {
                        break;
                    }
                    let (k, v) = line.split_once(':').unwrap();
                    assert!(headers
                        .insert(k.to_ascii_lowercase(), v.trim().to_owned())
                        .is_none());
                }
                assert_eq!(headers["host"], addr.to_string());
                let expect = headers.get("expect").is_some_and(|v| v == "100-continue");
                let mut body = Vec::new();
                if !expect || !reply.starts_with(b"HTTP/1.1 307") {
                    if expect {
                        reader
                            .get_mut()
                            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                            .unwrap();
                    }
                    body.resize(headers["content-length"].parse().unwrap(), 0);
                    reader.read_exact(&mut body).unwrap();
                }
                requests.push(Recorded {
                    method,
                    target,
                    headers,
                    body,
                });
                reader.get_mut().write_all(&reply).unwrap();
            }
            requests
        });
        Self {
            addr,
            expected,
            worker: Some(worker),
        }
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn finish(mut self) -> Vec<Recorded> {
        let worker = self.worker.take().unwrap();
        // Wake accept if the client made fewer calls than expected.
        if !worker.is_finished() {
            drop(TcpStream::connect(self.addr));
        }
        let requests = worker.join().unwrap();
        assert_eq!(requests.len(), self.expected);
        requests
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            drop(TcpStream::connect(self.addr));
            let _ = worker.join();
        }
    }
}

fn response(status: u16, headers: &str, body: impl AsRef<[u8]>) -> Vec<u8> {
    let body = body.as_ref();
    let mut bytes = format!(
        "HTTP/1.1 {status} Mock\r\n{headers}Content-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    bytes.extend_from_slice(body);
    bytes
}

fn ok(body: &str) -> Vec<u8> {
    response(200, "", body)
}

fn redirect(status: u16, location: &str) -> Vec<u8> {
    response(status, &format!("Location: {location}\r\n"), "")
}

fn s3_config(server: &Server) -> S3Config {
    S3Config {
        endpoint: server.endpoint(),
        access_key_id: "access".into(),
        secret_access_key: "secret".into(),
        session_token: Some("session".into()),
        ..S3Config::default()
    }
}

fn oss_config(server: &Server) -> OssConfig {
    OssConfig {
        endpoint: server.endpoint(),
        access_key_id: "access".into(),
        access_key_secret: "secret".into(),
        security_token: Some("session".into()),
        ..OssConfig::default()
    }
}

fn object_round_trip(
    scheme: &str,
    list_target: &str,
    register: impl FnOnce(&FileSystemRegistry, &Server) -> Result<()>,
) -> Result<Vec<Recorded>> {
    let data = b"\0\xffabc";
    let server = Server::new(vec![
        ok(""),
        response(200, "", data),
        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nLast-Modified: Thu, 01 Jan 1970 00:00:01 GMT\r\n\r\n".to_vec(),
        ok(concat!(
            "<ListBucketResult><Contents><Key>dir/a b</Key><Size>5</Size>",
            "<LastModified>1970-01-01T00:00:01Z</LastModified></Contents></ListBucketResult>"
        )),
        ok(""),
        response(204, "", ""),
    ]);
    let registry = FileSystemRegistry::new();
    register(&registry, &server)?;
    let (fs, dir) = registry.resolve(&format!("{scheme}://bucket/dir"))?;
    let file = dir.join("a b")?;
    fs.write(&file, data, NoOverwrite)?;
    assert_eq!(fs.read(&file)?, data);
    let status = fs.stat(&file)?;
    assert_eq!(status.path, file);
    assert!(!status.is_dir);
    assert_eq!(status.len, data.len() as u64);
    assert_eq!(status.modified_time_ms, 1000);
    assert_eq!(fs.list_status(&dir)?, [status]);
    fs.delete(&file, false)?;

    let requests = server.finish();
    let target = "/bucket/dir/a%20b";
    requests[0].check("PUT", target);
    assert_eq!(requests[0].body, data);
    requests[1].check("GET", target);
    requests[2].check("HEAD", target);
    requests[3].check("GET", list_target);
    requests[4].check("HEAD", target);
    requests[5].check("DELETE", target);
    assert!(requests[1..].iter().all(|req| req.body.is_empty()));
    Ok(requests)
}

#[test]
fn s3_and_s3a_sign_object_operations_with_sigv4() -> Result<()> {
    for scheme in ["s3", "s3a"] {
        let requests = object_round_trip(
            scheme,
            "/bucket?list-type=2&prefix=dir%2F&delimiter=%2F",
            |registry, server| registry.register_s3(s3_config(server)),
        )?;
        assert_eq!(requests[0].headers["if-none-match"], "*");
        for req in requests {
            req.check_s3();
        }
    }
    Ok(())
}

#[test]
fn s3_exclusive_rename_preserves_both_objects_on_conflict() -> Result<()> {
    let src = Path::parse("s3://bucket/from")?;
    let dst = Path::parse("s3://bucket/to")?;
    let server = Server::new(vec![ok("")]);
    let fs = S3FileSystem::new(s3_config(&server));
    let err = fs.rename_atomic(&src, &dst, NoOverwrite).unwrap_err();
    assert_eq!(err.message, "destination exists");
    server.finish()[0].check("HEAD", "/bucket/to");

    // A competing writer may create the destination after the HEAD. MinIO
    // enforces If-None-Match on PutObject but silently ignores it on CopyObject.
    for (header, status) in [
        ("Server: MinIO\r\n", 412),
        ("X-Minio-Error-Code: NoSuchKey\r\n", 200),
    ] {
        let mut replies = vec![
            response(404, header, ""),
            response(200, "", b"\0\xff"),
            response(status, "", ""),
        ];
        if status == 200 {
            replies.push(response(204, "", ""));
        }
        let server = Server::new(replies);
        let fs = S3FileSystem::new(s3_config(&server));
        let result = fs.rename_atomic(&src, &dst, NoOverwrite);
        if status == 412 {
            assert!(result.unwrap_err().message.contains("HTTP 412"));
        } else {
            result?;
        }
        let requests = server.finish();
        requests[0].check("HEAD", "/bucket/to");
        requests[1].check("GET", "/bucket/from");
        requests[2].check("PUT", "/bucket/to");
        assert_eq!(requests[2].body, b"\0\xff");
        assert_eq!(requests[2].headers["if-none-match"], "*");
        assert!(!requests[2].headers.contains_key("x-amz-copy-source"));
        requests[2].check_s3();
        if status == 200 {
            requests[3].check("DELETE", "/bucket/from");
        }
    }
    Ok(())
}

#[test]
fn s3_unsuffixed_directory_delete_checks_children_and_removes_marker() -> Result<()> {
    let dir = Path::parse("s3://bucket/dir")?;
    let marker = "<ListBucketResult><Contents><Key>dir/</Key></Contents></ListBucketResult>";
    let server = Server::new(vec![
        response(404, "", ""),
        ok("<ListBucketResult><CommonPrefixes><Prefix>dir/nested/</Prefix></CommonPrefixes></ListBucketResult>"),
        response(404, "", ""),
        ok(marker),
        response(204, "", ""),
    ]);
    let fs = S3FileSystem::new(s3_config(&server));
    assert_eq!(
        fs.delete(&dir, false).unwrap_err().message,
        "directory not empty"
    );
    fs.delete(&dir, false)?;
    let requests = server.finish();
    for pair in requests[..4].chunks_exact(2) {
        pair[0].check("HEAD", "/bucket/dir");
        pair[1].check("GET", "/bucket?list-type=2&prefix=dir%2F&delimiter=%2F");
    }
    requests[4].check("DELETE", "/bucket/dir/");
    Ok(())
}

#[test]
fn s3_directory_move_copies_all_pages_before_deleting_exact_keys() -> Result<()> {
    let src = Path::parse("s3://bucket/src")?;
    let dst = Path::parse("s3://bucket/dst/")?;
    for fail_last_copy in [true, false] {
        let mut replies = vec![
            response(404, "", ""),
            response(404, "", ""),
            ok("<ListBucketResult/>"),
            ok(concat!(
                "<ListBucketResult><Contents><Key>src/</Key></Contents>",
                "<IsTruncated>true</IsTruncated><NextContinuationToken>2+/</NextContinuationToken>",
                "</ListBucketResult>"
            )),
            response(404, "", ""),
            ok("<CopyObjectResult/>"),
            ok("<ListBucketResult><Contents><Key>src/a+b/x&amp;y</Key></Contents></ListBucketResult>"),
            response(404, "", ""),
        ];
        if fail_last_copy {
            replies.push(ok("<Error><Code>InternalError</Code></Error>"));
        } else {
            replies.push(ok("<CopyObjectResult/>"));
            replies.push(ok("<DeleteResult/>"));
        }
        let server = Server::new(replies);
        let fs = S3FileSystem::new(s3_config(&server));
        let result = fs.rename_directory(&src, &dst, NoOverwrite);
        if fail_last_copy {
            assert!(result.unwrap_err().message.contains("XML error"));
        } else {
            result?;
        }
        let requests = server.finish();
        requests[0].check("HEAD", "/bucket/src");
        requests[1].check("HEAD", "/bucket/dst");
        requests[2].check("GET", "/bucket?list-type=2&prefix=dst%2F&delimiter=%2F");
        requests[3].check("GET", "/bucket?list-type=2&prefix=src%2F");
        requests[5].check("PUT", "/bucket/dst/");
        assert_eq!(requests[5].headers["x-amz-copy-source"], "/bucket/src/");
        requests[6].check(
            "GET",
            "/bucket?list-type=2&prefix=src%2F&continuation-token=2%2B%2F",
        );
        requests[8].check("PUT", "/bucket/dst/a%2Bb/x%26y");
        assert_eq!(
            requests[8].headers["x-amz-copy-source"],
            "/bucket/src/a%2Bb/x%26y"
        );
        assert!(requests[..9]
            .iter()
            .all(|r| r.method != "POST" && r.method != "DELETE"));
        if !fail_last_copy {
            requests[9].check("POST", "/bucket?delete");
            assert_eq!(
                requests[9].body,
                concat!(
                    "<Delete><Object><Key>src/</Key></Object>",
                    "<Object><Key>src/a+b/x&amp;y</Key></Object><Quiet>true</Quiet></Delete>"
                )
                .as_bytes()
            );
        }
    }
    Ok(())
}

#[test]
fn s3_directory_move_refuses_overlapping_and_occupied_prefixes() -> Result<()> {
    let server = Server::new(vec![
        response(404, "", ""),
        ok("<ListBucketResult><Contents><Key>dst/keep</Key></Contents></ListBucketResult>"),
        response(404, "", ""),
        ok("<ListBucketResult><Contents><Key>dst/</Key></Contents></ListBucketResult>"),
    ]);
    let fs = S3FileSystem::new(s3_config(&server));
    let src = Path::parse("s3://bucket/src/")?;
    let dst = Path::parse("s3://bucket/dst")?;
    for invalid in ["s3://bucket/", "s3://bucket/src/nested", "s3://other/dst"] {
        assert!(fs
            .rename_directory(&src, &Path::parse(invalid)?, Overwrite)
            .is_err());
    }
    assert!(fs.rename_directory(&src, &dst, Overwrite).is_err());
    assert!(fs.rename_directory(&src, &dst, NoOverwrite).is_err());
    assert!(server
        .finish()
        .iter()
        .all(|r| matches!(r.method.as_str(), "HEAD" | "GET")));
    Ok(())
}

#[test]
fn s3_and_s3a_sign_and_complete_multipart_uploads() -> Result<()> {
    for scheme in ["s3", "s3a"] {
        let server = Server::new(vec![
            ok("<InitiateMultipartUploadResult><UploadId>id+/=</UploadId></InitiateMultipartUploadResult>"),
            response(200, "ETag: \"first\"\r\n", ""),
            response(200, "ETag: \"last\"\r\n", ""),
            ok("<CompleteMultipartUploadResult/>"),
        ]);
        let registry = FileSystemRegistry::new();
        registry.register_s3(S3Config {
            multipart_threshold_bytes: 5,
            multipart_part_size_bytes: 3,
            ..s3_config(&server)
        })?;
        let (fs, file) = registry.resolve(&format!("{scheme}://bucket/key"))?;
        fs.write(&file, b"abc\0\xff", NoOverwrite)?;

        let requests = server.finish();
        for req in &requests {
            req.check_s3();
        }
        requests[0].check("POST", "/bucket/key?uploads");
        assert!(requests[0].body.is_empty());
        requests[1].check("PUT", "/bucket/key?partNumber=1&uploadId=id%2B%2F%3D");
        assert_eq!(requests[1].body, b"abc");
        requests[2].check("PUT", "/bucket/key?partNumber=2&uploadId=id%2B%2F%3D");
        assert_eq!(requests[2].body, b"\0\xff");
        requests[3].check("POST", "/bucket/key?uploadId=id%2B%2F%3D");
        assert_eq!(requests[3].headers["if-none-match"], "*");
        assert_eq!(requests[3].headers["content-type"], "application/xml");
        assert_eq!(
            requests[3].body,
            concat!(
                "<CompleteMultipartUpload>",
                r#"<Part><PartNumber>1</PartNumber><ETag>"first"</ETag></Part>"#,
                r#"<Part><PartNumber>2</PartNumber><ETag>"last"</ETag></Part>"#,
                "</CompleteMultipartUpload>"
            )
            .as_bytes()
        );
    }
    Ok(())
}

#[test]
fn oss_signs_object_operations_with_hmac_sha1_and_sha256() -> Result<()> {
    use OssSignatureVersion::{V1, V4};
    for signature_version in [V1, V4] {
        let requests = object_round_trip(
            "oss",
            "/bucket?prefix=dir%2F&delimiter=%2F",
            |registry, server| {
                registry.register_oss(OssConfig {
                    signature_version,
                    region: Some("cn-hangzhou".into()),
                    ..oss_config(server)
                })
            },
        )?;
        assert_eq!(requests[0].headers["x-oss-forbid-overwrite"], "true");
        for req in requests {
            assert_eq!(req.headers["x-oss-security-token"], "session");
            let method = &req.method;
            let forbid = if method == "PUT" {
                "x-oss-forbid-overwrite:true\n"
            } else {
                ""
            };
            // LIST signs the bucket root. Only V4 includes the sorted filters.
            let (resource, query) = if req.target.contains('?') {
                ("/bucket/", "delimiter=%2F&prefix=dir%2F")
            } else {
                ("/bucket/dir/a b", "")
            };
            let expected = match signature_version {
                V1 => {
                    let date = &req.headers["date"];
                    assert!(http::parse_timestamp(date).is_some());
                    let signed = format!(
                        "{method}\n\n\n{date}\n{forbid}x-oss-security-token:session\n{resource}"
                    );
                    let signature =
                        crypto::base64(&crypto::hmac_sha1(b"secret", signed.as_bytes()));
                    format!("OSS access:{signature}")
                }
                V4 => {
                    let date = &req.headers["x-oss-date"];
                    assert_eq!(date.len(), 16);
                    assert_eq!(req.headers["x-oss-content-sha256"], "UNSIGNED-PAYLOAD");
                    let scope = format!("{}/cn-hangzhou/oss/aliyun_v4_request", &date[..8]);
                    let canonical = format!(
                        "{method}\n{}\n{query}\nhost:{}\nx-oss-content-sha256:UNSIGNED-PAYLOAD\n\
                         x-oss-date:{date}\n{forbid}x-oss-security-token:session\n\nhost\nUNSIGNED-PAYLOAD",
                        crypto::encode_path(resource), req.headers["host"]
                    );
                    let signature = object_store::v4_signature(
                        "OSS4-HMAC-SHA256",
                        "aliyun_v4secret",
                        date,
                        &scope,
                        &canonical,
                    );
                    format!("OSS4-HMAC-SHA256 Credential=access/{scope},AdditionalHeaders=host,Signature={signature}")
                }
            };
            assert_eq!(req.headers["authorization"], expected);
        }
    }
    Ok(())
}

#[test]
fn remote_schemes_are_opt_in_and_check_paths() -> Result<()> {
    let registry = FileSystemRegistry::with_defaults();
    let schemes = ["hdfs", "s3", "s3a", "oss"];
    for scheme in schemes {
        assert!(registry.get_for_uri(&format!("{scheme}://b/key")).is_err());
    }
    registry.register_hdfs(WebHdfsConfig::default())?;
    registry.register_s3(S3Config::default())?;
    registry.register_oss(OssConfig::default())?;
    for scheme in schemes {
        let (fs, path) = registry.resolve(&format!("{scheme}://b/key"))?;
        assert_eq!(fs.scheme(), scheme);
        assert!(fs.read(&Path::parse("file:///other")?).is_err());
        assert!(fs
            .rename_atomic(
                &path,
                &Path::parse(&format!("{scheme}://other/key"))?,
                Overwrite
            )
            .is_err());
    }
    assert!(registry.get_for_uri("s3:///no-bucket").is_err());
    assert!(registry.get_for_uri("oss://user@host/path").is_err());
    assert!(registry.get_for_uri("hdfs:///no-authority").is_err());
    assert!(registry.get_for_uri("file:///tmp").is_ok());
    assert!(registry.get_for_uri("mem://bucket/key").is_ok());
    Ok(())
}

#[test]
fn webhdfs_redirects_create_and_open_and_forwards_namenode_auth() -> Result<()> {
    let data_node = Server::new(vec![
        response(201, "", ""),
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: Chunked\r\n\r\n2;ext=y\r\n\0\xff\r\n3\r\nabc\r\n0\r\nX-Trailer: yes\r\n\r\n".to_vec(),
    ]);
    let name_node = Server::new(vec![
        redirect(
            307,
            &format!("{}/upload?delegation=dn", data_node.endpoint()),
        ),
        redirect(307, &format!("{}/stream?offset=0", data_node.endpoint())),
        ok(r#"{"FileStatus":{"type":"FILE","length":5,"modificationTime":12345}}"#),
        response(404, "", ""),
        ok(
            r#"{"FileStatuses":{"FileStatus":[{"pathSuffix":"zz","type":"DIRECTORY","length":0,"modificationTime":22},{"pathSuffix":"a b","type":"FILE","length":5,"modificationTime":12345}]}}"#,
        ),
        ok(r#"{"boolean":true}"#),
        ok(r#"{"boolean":true}"#),
        ok(r#"{"boolean":true}"#),
    ]);
    let registry = FileSystemRegistry::new();
    registry.register_hdfs(WebHdfsConfig {
        endpoint: name_node.endpoint(),
        user_name: Some("a b".into()),
        delegation_token: Some("abc+/=".into()),
        kerberos_auth_header: Some("Negotiate ticket".into()),
        ..WebHdfsConfig::default()
    })?;
    let (fs, dir) = registry.resolve("hdfs://nameservice/dir")?;
    let file = dir.join("a b")?;
    fs.write(&file, b"\0\xffabc", NoOverwrite)?;
    assert_eq!(fs.read(&file)?, b"\0\xffabc");
    let status = fs.stat(&file)?;
    assert_eq!(status.len, 5);
    assert_eq!(status.modified_time_ms, 12345);
    assert!(!fs.exists(&dir.join("missing")?)?);
    let entries = fs.list_status(&dir)?;
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0], status);
    assert_eq!(entries[1].path, dir.join("zz")?);
    assert!(entries[1].is_dir);
    fs.mkdirs(&dir)?;
    fs.rename_atomic(&file, &dir.join("c+d")?, Overwrite)?;
    fs.delete(&dir, true)?;

    let requests = name_node.finish();
    for (req, (method, operation)) in requests.iter().zip([
        ("PUT", "/dir/a%20b?op=CREATE&overwrite=false"),
        ("GET", "/dir/a%20b?op=OPEN"),
        ("GET", "/dir/a%20b?op=GETFILESTATUS"),
        ("GET", "/dir/missing?op=GETFILESTATUS"),
        ("GET", "/dir?op=LISTSTATUS"),
        ("PUT", "/dir?op=MKDIRS"),
        (
            "PUT",
            "/dir/a%20b?op=RENAME&destination=%2Fdir%2Fc%2Bd&renameoptions=OVERWRITE",
        ),
        ("DELETE", "/dir?op=DELETE&recursive=true"),
    ]) {
        req.check(
            method,
            &format!("/webhdfs/v1{operation}&user.name=a%20b&delegation=abc%2B%2F%3D"),
        );
        assert_eq!(req.headers["authorization"], "Negotiate ticket");
        assert_eq!(req.headers["x-hadoop-delegation-token"], "abc+/=");
        assert!(req.body.is_empty());
    }
    let requests = data_node.finish();
    requests[0].check("PUT", "/upload?delegation=dn");
    assert_eq!(requests[0].body, b"\0\xffabc");
    requests[1].check("GET", "/stream?offset=0");
    for req in requests {
        assert!(!req.headers.contains_key("authorization"));
        assert!(!req.headers.contains_key("x-hadoop-delegation-token"));
    }
    Ok(())
}

#[test]
fn webhdfs_direct_gateway_derived_endpoint_and_failure_mapping() -> Result<()> {
    let gateway = Server::new(vec![
        response(201, "", ""),
        ok("data"),
        ok(r#"{"boolean":false}"#),
        response(403, "", "sensitive error"),
        ok("not JSON"),
        ok(r#"{"FileStatus":{}}"#),
    ]);
    let fs = HadoopFileSystem::new(WebHdfsConfig::default());
    let file = Path::parse(&format!("hdfs://{}/file", gateway.addr))?;
    fs.write(&file, b"data", Overwrite)?;
    assert_eq!(fs.read(&file)?, b"data");
    assert!(fs.delete(&file, false).is_err());
    let err = fs.exists(&file).unwrap_err();
    assert!(err.message.contains("403") && !err.message.contains("sensitive"));
    assert!(fs.list_status(&file).is_err());
    assert!(fs.stat(&file).is_err());
    let requests = gateway.finish();
    requests[0].check("PUT", "/webhdfs/v1/file?op=CREATE&overwrite=true");
    assert_eq!(requests[0].body, b"data");
    requests[2].check("DELETE", "/webhdfs/v1/file?op=DELETE&recursive=false");
    Ok(())
}

#[test]
fn webhdfs_stages_and_cleans_up_a_failed_atomic_write() -> Result<()> {
    let server = Server::new(vec![
        response(201, "", ""),
        ok(""),
        response(201, "", ""),
        ok(r#"{"boolean":false}"#),
        ok(r#"{"boolean":true}"#),
    ]);
    let fs = HadoopFileSystem::new(WebHdfsConfig {
        endpoint: server.endpoint(),
        ..WebHdfsConfig::default()
    });
    let path = Path::parse("hdfs:///dir/file")?;
    fs.write_atomic(&path, b"first", Overwrite)?;
    assert!(fs.write_atomic(&path, b"second", NoOverwrite).is_err());
    let requests = server.finish();
    for (index, options) in [(0, "OVERWRITE"), (2, "NONE")] {
        let temp = requests[index].target.split_once('?').unwrap().0;
        assert!(temp.starts_with("/webhdfs/v1/dir/.flink-"));
        requests[index].check("PUT", &format!("{temp}?op=CREATE&overwrite=false"));
        requests[index + 1].check(
            "PUT",
            &format!("{temp}?op=RENAME&destination=%2Fdir%2Ffile&renameoptions={options}"),
        );
        if index == 2 {
            requests[4].check("DELETE", &format!("{temp}?op=DELETE&recursive=false"));
        }
    }
    Ok(())
}

#[test]
fn http_relative_302_preserves_method_body_and_limits_redirects() -> Result<()> {
    let mut replies = vec![redirect(302, "gateway?stage=2"), response(201, "", "")];
    replies.extend(vec![redirect(302, "/loop"); 6]);
    let server = Server::new(replies);
    let fs = HadoopFileSystem::new(WebHdfsConfig {
        endpoint: server.endpoint(),
        ..WebHdfsConfig::default()
    });
    let path = Path::parse("hdfs://node/dir/file")?;
    fs.write(&path, b"body", NoOverwrite)?;
    assert!(fs.read(&path).unwrap_err().message.contains("too many"));
    let requests = server.finish();
    requests[1].check("PUT", "/webhdfs/v1/dir/gateway?stage=2");
    assert_eq!(requests[0].body, requests[1].body);
    assert_eq!(requests[1].body, b"body");
    Ok(())
}

#[test]
fn http_rejects_truncated_and_ambiguous_framing() -> Result<()> {
    let server = Server::new(vec![
        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nx".to_vec(),
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nx".to_vec(),
        b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
            .to_vec(),
        b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nx".to_vec(),
        response(307, "", ""),
    ]);
    let fs = HadoopFileSystem::new(WebHdfsConfig {
        endpoint: server.endpoint(),
        ..WebHdfsConfig::default()
    });
    let file = Path::parse("hdfs://node/file")?;
    for _ in 0..3 {
        assert_eq!(fs.read(&file).unwrap_err().code, ErrorCode::Network);
    }
    assert_eq!(fs.read(&file)?, b"x");
    assert!(fs.read(&file).unwrap_err().message.contains("location"));
    server.finish();
    Ok(())
}

#[test]
fn http_timeouts_and_header_validation() -> Result<()> {
    // The kernel completes the handshake but no server sends a reply.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let mut cfg = WebHdfsConfig {
        endpoint: format!("http://{}", listener.local_addr()?),
        read_timeout_ms: 20,
        ..WebHdfsConfig::default()
    };
    let file = Path::parse("hdfs://node/key")?;
    let read_error = |config: &WebHdfsConfig| {
        HadoopFileSystem::new(config.clone())
            .read(&file)
            .unwrap_err()
            .code
    };
    assert_eq!(read_error(&cfg), ErrorCode::Network);
    cfg.kerberos_auth_header = Some("bad\r\nInjected: header".into());
    assert_eq!(read_error(&cfg), ErrorCode::Config);
    cfg.kerberos_auth_header = None;
    cfg.endpoint = "https://example.invalid".into();
    assert_eq!(read_error(&cfg), ErrorCode::Config);
    Ok(())
}

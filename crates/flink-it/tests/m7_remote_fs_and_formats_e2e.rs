//! M7-Step1 loopback protocol, checkpoint and table format integration tests.
mod m7;

use flink_core::{state::v1, IntSerializer, JobID, OperatorID, SubtaskIndex};
use flink_filesystems::{
    crypto, FileSystemRegistry, OssConfig, Path, S3Config, WebHdfsConfig, WriteMode,
};
use flink_formats::{
    AvroBulkWriter, AvroContainerReader, AvroRowDataDeserializationSchema,
    AvroRowDataSerializationSchema, AvroSchema, DeserializationSchema, JsonFormat, OrcBulkWriter,
    OrcColumnarRowInputFormat, OrcFormatOptions, OrcTypeDescription, ParquetBulkWriter,
    ParquetColumnarRowInputFormat, ParquetFormatOptions, ParquetSchema, PbMessageDescriptor,
    PbRowDataDeserializationSchema, PbRowDataSerializationSchema, SerializationSchema,
};
use flink_state::{
    encode_checkpoint_metadata, BarrierOptions, CheckpointBarrier, CheckpointStorageAccess,
    CheckpointType, CompletedCheckpointPayload, DefaultOperatorStateBackend, FsCheckpointStorage,
    OperatorStateBackend, OperatorSubtaskState, SnapshotResult, SnapshotStrategy,
    StreamStateHandle,
};
use flink_table_common::{Column, FieldValue, LogicalType, RowData, RowKind, Schema};
use m7::remote_fs_mock_server::{http_request, MockServer, Protocol, RecordedRequest, Response};
use rh_common_error::Result as FlinkResult;
use rh_common_fs::LocalFileSystem;
use serde_json::{json, Value};
use std::{fs, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

struct Client<'a> {
    server: &'a MockServer,
    headers: &'a [(&'a str, &'a str)],
}

impl Client<'_> {
    async fn send(&self, method: &str, target: &str, body: &[u8], status: u16) -> Response {
        let response = http_request(self.server.addr, method, target, self.headers, body)
            .await
            .unwrap_or_else(|e| panic!("{method} {target}: {e}"));
        assert_eq!(response.status, status, "{method} {target}: {response:?}");
        response
    }

    async fn json(&self, method: &str, target: &str) -> Value {
        let response = self.send(method, target, b"", 200).await;
        assert_eq!(response.headers["content-type"], "application/json");
        serde_json::from_slice(&response.body).unwrap()
    }
}

#[tokio::test]
async fn webhdfs_mock_server_supports_full_file_lifecycle_and_token_forwarding() -> TestResult {
    let server = MockServer::start(Protocol::WebHdfs).await?;
    let auth = Client {
        server: &server,
        headers: &[("Authorization", "Negotiate m7-ticket")],
    };
    let token = Client {
        server: &server,
        headers: &[("Expect", "100-continue")],
    };
    let data = b"part\x00\xff\r\n";
    let success = json!({"boolean": true});

    assert_eq!(auth.json("PUT", "/webhdfs/v1/job?op=MKDIRS").await, success);
    let create = "/webhdfs/v1/job/part%201?op=CREATE&delegation=a%2Bb%2F%3D%26";
    let redirect = token.send("PUT", create, data, 307).await;
    let location = redirect.headers["location"]
        .strip_prefix(&format!("http://{}", server.addr))
        .unwrap();
    assert!(location.starts_with("/datanode/"));
    token.send("PUT", location, data, 201).await;

    let status = auth
        .json("GET", "/webhdfs/v1/job/part%201?op=GETFILESTATUS")
        .await;
    let file = &status["FileStatus"];
    assert_eq!(file["type"], "FILE");
    assert_eq!(file["pathSuffix"], "");
    assert_eq!(file["length"], data.len());
    let open = "/webhdfs/v1/job/part%201?op=OPEN";
    assert_eq!(auth.send("GET", open, b"", 200).await.body.as_ref(), data);
    let listing = auth.json("GET", "/webhdfs/v1/job?op=LISTSTATUS").await;
    let children = listing["FileStatuses"]["FileStatus"].as_array().unwrap();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0]["pathSuffix"], "part 1");
    assert_eq!(children[0]["length"], data.len());

    let rename = "/webhdfs/v1/job/part%201?op=RENAME&destination=%2Fjob%2Ffinal";
    assert_eq!(auth.json("PUT", rename).await, success);
    auth.send("GET", open, b"", 404).await;
    let renamed = "/webhdfs/v1/job/final?op=OPEN";
    assert_eq!(
        auth.send("GET", renamed, b"", 200).await.body.as_ref(),
        data
    );
    assert_eq!(
        auth.json("DELETE", "/webhdfs/v1/job/final?op=DELETE&recursive=false")
            .await,
        success
    );
    auth.send("GET", renamed, b"", 404).await;

    // The two-step form also supports an empty file.
    let redirect = auth
        .send("PUT", "/webhdfs/v1/job/empty?op=CREATE", b"", 307)
        .await;
    let location = redirect.headers["location"]
        .strip_prefix(&format!("http://{}", server.addr))
        .unwrap();
    auth.send("PUT", location, b"", 201).await;
    assert!(auth
        .send("GET", "/webhdfs/v1/job/empty?op=OPEN", b"", 200)
        .await
        .body
        .is_empty());
    // A direct CREATE with a body skips the redirect.
    auth.send("PUT", "/webhdfs/v1/job/next?op=CREATE", data, 201)
        .await;
    assert_eq!(
        auth.send("GET", "/webhdfs/v1/job/next?op=OPEN", b"", 200)
            .await
            .body
            .as_ref(),
        data
    );
    assert_eq!(
        auth.json("DELETE", "/webhdfs/v1/job?op=DELETE&recursive=false")
            .await,
        json!({"boolean": false})
    );
    assert_eq!(
        auth.json("DELETE", "/webhdfs/v1/job?op=DELETE&recursive=true")
            .await,
        success
    );
    auth.send("GET", "/webhdfs/v1/job/next?op=OPEN", b"", 404)
        .await;

    let requests = server.requests();
    let uploads: Vec<_> = requests
        .iter()
        .filter(|req| req.query.contains_key("delegation"))
        .collect();
    assert_eq!(uploads.len(), 2);
    assert_eq!(uploads[0].path, "/webhdfs/v1/job/part 1");
    assert_eq!(uploads[1].path, "/datanode/job/part 1");
    for req in uploads {
        assert_eq!(req.method, "PUT");
        assert_eq!(req.query["op"], "CREATE");
        assert_eq!(req.query["delegation"], "a+b/=&");
        assert!(!req.headers.contains_key("authorization"));
    }
    assert_eq!(requests[0].headers["authorization"], "Negotiate m7-ticket");
    server.shutdown().await?;
    Ok(())
}

fn xml_body(response: &Response) -> &str {
    assert_eq!(response.headers["content-type"], "application/xml");
    std::str::from_utf8(&response.body).unwrap()
}

fn element<'a>(xml: &'a str, tag: &str) -> &'a str {
    let (_, rest) = xml.split_once(&format!("<{tag}>")).unwrap();
    rest.split_once(&format!("</{tag}>")).unwrap().0
}

async fn object_lifecycle(client: &Client<'_>, list: &str, copy_header: &str) {
    let key = "/bucket/logs/a%26b";
    let data = b"\x00\xfe\xff\r\n\r\n";
    let put = client.send("PUT", key, data, 200).await;
    let etag = &put.headers["etag"];
    assert!(!etag.is_empty());
    let head = client.send("HEAD", key, b"", 200).await;
    assert!(head.body.is_empty());
    assert_eq!(head.headers["content-length"], data.len().to_string());
    assert_eq!(&head.headers["etag"], etag);
    let get = client.send("GET", key, b"", 200).await;
    assert_eq!(get.body.as_ref(), data);
    assert_eq!(&get.headers["etag"], etag);

    // Neither a similar prefix nor the same key in another bucket may leak.
    client.send("PUT", "/bucket/logs-old/a", b"skip", 200).await;
    client.send("PUT", "/other/logs/a%26b", b"other", 200).await;
    let result = client.send("GET", list, b"", 200).await;
    let xml = xml_body(&result);
    assert!(xml.starts_with("<ListBucketResult") && xml.ends_with("</ListBucketResult>"));
    assert_eq!(element(xml, "Name"), "bucket");
    assert_eq!(element(xml, "Prefix"), "logs/");
    assert_eq!(element(xml, "IsTruncated"), "false");
    assert_eq!(xml.matches("<Contents>").count(), 1);
    assert_eq!(element(xml, "Key"), "logs/a&amp;b");
    assert_eq!(element(xml, "Size"), data.len().to_string());
    assert_eq!(element(xml, "ETag"), etag);
    if list.contains("list-type=2") {
        assert_eq!(element(xml, "KeyCount"), "1");
    }

    let mut headers = client.headers.to_vec();
    headers.push((copy_header, key));
    let copy = Client {
        server: client.server,
        headers: &headers,
    };
    let published = "/bucket/final";
    copy.send("PUT", published, b"", 200).await;
    client.send("DELETE", key, b"", 204).await;
    client.send("GET", key, b"", 404).await;
    assert_eq!(
        client.send("GET", published, b"", 200).await.body.as_ref(),
        data
    );
    assert_eq!(
        client
            .send("GET", "/other/logs/a%26b", b"", 200)
            .await
            .body
            .as_ref(),
        b"other"
    );
}

const SIGV4: &[(&str, &str)] = &[
    ("Authorization", "AWS4-HMAC-SHA256 Credential=fixture/20260101/local/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=test"),
    ("X-Amz-Date", "20260101T000000Z"),
    ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
];

#[tokio::test]
async fn s3_mock_server_supports_sigv4_headers_single_and_multipart_upload() -> TestResult {
    let server = MockServer::start(Protocol::S3).await?;
    let client = Client {
        server: &server,
        headers: SIGV4,
    };
    object_lifecycle(
        &client,
        "/bucket?list-type=2&prefix=logs%2F",
        "x-amz-copy-source",
    )
    .await;

    let key = "/bucket/checkpoints/42";
    let init = client
        .send("POST", &format!("{key}?uploads"), b"", 200)
        .await;
    let xml = xml_body(&init);
    assert!(xml.starts_with("<InitiateMultipartUploadResult"));
    assert_eq!(element(xml, "Bucket"), "bucket");
    assert_eq!(element(xml, "Key"), "checkpoints/42");
    let id = element(xml, "UploadId");
    assert!(!id.is_empty());
    let upload = format!("{key}?uploadId={id}");
    // Arrive out of order and span multiple TCP reads.
    let first = vec![0xab; 32 * 1024 + 1];
    let second = b"\xff\x00tail";
    let p2 = client
        .send("PUT", &format!("{upload}&partNumber=2"), second, 200)
        .await;
    let p1 = client
        .send("PUT", &format!("{upload}&partNumber=1"), &first, 200)
        .await;
    assert_ne!(p1.headers["etag"], p2.headers["etag"]);
    client.send("GET", key, b"", 404).await;
    let completion = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
        p1.headers["etag"], p2.headers["etag"]
    );
    let stale = completion.replace(&p1.headers["etag"], "\"stale\"");
    client.send("POST", &upload, stale.as_bytes(), 400).await;
    client.send("GET", key, b"", 404).await;
    let done = client
        .send("POST", &upload, completion.as_bytes(), 200)
        .await;
    let xml = xml_body(&done);
    assert!(xml.starts_with("<CompleteMultipartUploadResult"));
    assert_eq!(element(xml, "Key"), "checkpoints/42");
    let get = client.send("GET", key, b"", 200).await;
    assert_eq!(get.headers["etag"], element(xml, "ETag"));
    assert_eq!(get.body.as_ref(), [first.as_slice(), second].concat());
    client
        .send("POST", &upload, completion.as_bytes(), 404)
        .await;

    let requests = server.requests();
    assert!(requests.iter().any(|r| r.query.contains_key("uploads")));
    for req in requests {
        assert!(req.headers["authorization"].starts_with("AWS4-HMAC-SHA256 "));
        assert_eq!(req.headers["x-amz-date"], "20260101T000000Z");
        assert_eq!(req.headers["x-amz-content-sha256"], "UNSIGNED-PAYLOAD");
    }
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn oss_mock_server_supports_object_lifecycle_and_auth_headers() -> TestResult {
    let server = MockServer::start(Protocol::Oss).await?;
    let headers = [
        ("Authorization", "OSS fixture:test"),
        ("Date", "Thu, 01 Jan 2026 00:00:00 GMT"),
    ];
    let client = Client {
        server: &server,
        headers: &headers,
    };
    object_lifecycle(&client, "/bucket?prefix=logs%2F", "x-oss-copy-source").await;
    let requests = server.requests();
    assert!(requests
        .iter()
        .any(|r| r.query.get("prefix").is_some_and(|s| s == "logs/")));
    for req in requests {
        assert_eq!(req.headers["authorization"], "OSS fixture:test");
        assert_eq!(req.headers["date"], headers[1].1);
    }
    let v4 = [
        ("Authorization", "OSS4-HMAC-SHA256 Credential=fixture"),
        ("x-oss-date", "20260101T000000Z"),
    ];
    let client = Client {
        server: &server,
        headers: &v4,
    };
    client.send("HEAD", "/bucket/logs-old/a", b"", 200).await;
    let last = server.requests().pop().unwrap();
    assert_eq!(last.headers["authorization"], v4[0].1);
    assert_eq!(last.headers["x-oss-date"], v4[1].1);
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn mock_servers_reject_invalid_credentials_and_release_idle_connections() -> TestResult {
    let server = MockServer::start(Protocol::S3).await?;
    let addr = server.addr;
    let _idle = TcpStream::connect(addr).await?;
    let wrong_scheme = [("Authorization", "Bearer fixture"), SIGV4[1], SIGV4[2]];
    let no_date = [SIGV4[0], SIGV4[2]];
    for headers in [&wrong_scheme[..], &no_date, &SIGV4[..2]] {
        let client = Client {
            server: &server,
            headers,
        };
        client.send("PUT", "/bucket/key", b"denied", 403).await;
    }
    let signed = Client {
        server: &server,
        headers: SIGV4,
    };
    signed.send("GET", "/bucket/key", b"", 404).await;
    assert_eq!(server.requests().len(), 4);
    timeout(Duration::from_secs(5), server.shutdown()).await??;
    let _rebound = TcpListener::bind(addr).await?;

    let oss = MockServer::start(Protocol::Oss).await?;
    for headers in [
        &[("Authorization", "OSS fixture:test")][..],
        &[
            ("Authorization", "Bearer test"),
            ("x-oss-date", "20260101T000000Z"),
        ],
    ] {
        let client = Client {
            server: &oss,
            headers,
        };
        client.send("PUT", "/bucket/key", b"denied", 403).await;
    }
    oss.shutdown().await?;
    let hdfs = MockServer::start(Protocol::WebHdfs).await?;
    let anonymous = Client {
        server: &hdfs,
        headers: &[],
    };
    anonymous
        .send("PUT", "/webhdfs/v1/job?op=MKDIRS&delegation=", b"", 403)
        .await;
    hdfs.shutdown().await?;
    Ok(())
}

struct TestDir(PathBuf);

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn m7_baseline_fs_registry_and_table_row_format_roundtrip() -> TestResult {
    let tmp = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    fs::create_dir_all(&tmp)?;
    let dir = tmp.join(format!("m7-rows-{}", std::process::id()));
    fs::create_dir(&dir)?;
    let local = TestDir(dir);
    let registry = FileSystemRegistry::new();
    let schema = Schema::new(vec![
        Column::new("id", LogicalType::BigInt).not_null(),
        Column::new("name", LogicalType::VarChar),
        Column::new("payload", LogicalType::VarBinary),
    ])
    .with_primary_key(vec!["id".into()]);
    let rows = vec![
        RowData::insert(vec![
            FieldValue::BigInt(42),
            FieldValue::VarChar("上海,\nM7".into()),
            FieldValue::Null,
        ]),
        RowData::with_kind(
            RowKind::UpdateAfter,
            vec![
                FieldValue::BigInt(42),
                FieldValue::Null,
                FieldValue::VarBinary(vec![0, 128, 255]),
            ],
        ),
    ];
    let format = JsonFormat::<(Schema, Vec<RowData>)>::new();
    let expected = (schema, rows);
    let bytes = format.serialize(&expected)?;
    let file = format!("file://{}", local.0.display());
    for (scheme, uri) in [("mem", "mem://m7/rows"), ("file", file.as_str())] {
        let (fs, root) = registry.resolve(uri)?;
        assert_eq!(fs.scheme(), scheme);
        let pending = root.join("rows.pending")?;
        let published = root.join("rows.json")?;
        fs.write_atomic(&pending, &bytes, WriteMode::NoOverwrite)?;
        fs.rename_atomic(&pending, &published, WriteMode::NoOverwrite)?;
        assert!(!fs.exists(&pending)?);
        let (reader, path) = registry.resolve(&published.to_string())?;
        let status = reader.stat(&path)?;
        assert_eq!(status.len, bytes.len() as u64);
        assert_eq!(reader.list_status(&root)?, [status]);
        let stored = reader.read(&path)?;
        assert_eq!(stored, bytes);
        let actual = format.deserialize(&stored)?;
        assert_eq!(actual, expected);
        assert!(actual
            .1
            .iter()
            .all(|row| row.arity() == actual.0.columns.len()));
        reader.delete(&path, false)?;
        assert!(!fs.exists(&published)?);
    }
    Ok(())
}

const DELEGATION_TOKEN: &str = "m7+/=&";
const PART_SIZE: usize = 512 * 1024;

struct RemoteServers {
    hdfs: MockServer,
    s3: MockServer,
    oss: MockServer,
}

impl RemoteServers {
    fn registry(&self) -> FlinkResult<Arc<FileSystemRegistry>> {
        let registry = Arc::new(FileSystemRegistry::new());
        registry.register_hdfs(WebHdfsConfig {
            endpoint: format!("http://{}", self.hdfs.addr),
            delegation_token: Some(DELEGATION_TOKEN.into()),
            ..WebHdfsConfig::default()
        })?;
        registry.register_s3(S3Config {
            endpoint: format!("http://{}", self.s3.addr),
            region: "m7-test-1".into(),
            access_key_id: "m7-access".into(),
            secret_access_key: "m7-secret".into(),
            session_token: Some("s3-session".into()),
            multipart_threshold_bytes: 2 * PART_SIZE,
            multipart_part_size_bytes: PART_SIZE,
            ..S3Config::default()
        })?;
        registry.register_oss(OssConfig {
            endpoint: format!("http://{}", self.oss.addr),
            access_key_id: "m7-access".into(),
            access_key_secret: "m7-secret".into(),
            security_token: Some("oss-session".into()),
            ..OssConfig::default()
        })?;
        Ok(registry)
    }
}

async fn with_remote_servers(test: fn(&RemoteServers) -> FlinkResult<()>) -> TestResult {
    let servers = Arc::new(RemoteServers {
        hdfs: MockServer::start(Protocol::WebHdfs).await?,
        s3: MockServer::start(Protocol::S3).await?,
        oss: MockServer::start(Protocol::Oss).await?,
    });
    // The real clients use blocking sockets. Keep Tokio free to serve requests,
    // and join all listeners even if the client returns an error or panics.
    let endpoints = servers.clone();
    let result = tokio::task::spawn_blocking(move || test(&endpoints)).await;
    let RemoteServers { hdfs, s3, oss } = Arc::into_inner(servers).unwrap();
    let (hdfs, s3, oss) = tokio::join!(hdfs.shutdown(), s3.shutdown(), oss.shutdown());
    hdfs?;
    s3?;
    oss?;
    result??;
    Ok(())
}

fn check_multipart(requests: &[RecordedRequest], key: &str, data: &[u8]) {
    let upload: Vec<_> = requests
        .iter()
        .filter(|r| r.path == key && !r.query.is_empty())
        .collect();
    let [init, parts @ .., complete] = upload.as_slice() else {
        panic!("missing multipart upload for {key}");
    };
    assert_eq!(init.method, "POST");
    assert!(init.query.contains_key("uploads"));
    assert_eq!(complete.method, "POST");
    assert_eq!(complete.headers["content-type"], "application/xml");
    assert_eq!(complete.headers["if-none-match"], "*");
    let id = &complete.query["uploadId"];
    assert!(!id.is_empty());
    assert_eq!(parts.len(), 3);
    for (index, (part, chunk)) in parts.iter().zip(data.chunks(PART_SIZE)).enumerate() {
        assert_eq!(part.method, "PUT");
        assert_eq!(&part.query["uploadId"], id);
        assert_eq!(part.query["partNumber"], (index + 1).to_string());
        assert_eq!(part.headers["content-length"], chunk.len().to_string());
        assert_eq!(
            part.headers["x-amz-content-sha256"],
            crypto::hex(&crypto::sha256(chunk))
        );
    }
}

#[tokio::test]
async fn registered_remote_filesystems_route_authenticated_file_lifecycles() -> TestResult {
    with_remote_servers(|servers| {
        let registry = servers.registry()?;
        // Distinct parts including a short tail make ordering and truncation visible.
        let large: Vec<_> = (0..2 * PART_SIZE + 17).map(|i| (i % 251) as u8).collect();
        for scheme in ["hdfs", "s3", "s3a", "oss"] {
            let (fs, dir) = registry.resolve(&format!("{scheme}://bucket/{scheme}/"))?;
            assert_eq!(fs.scheme(), scheme);
            fs.mkdirs(&dir)?;
            assert!(fs.stat(&dir)?.is_dir);
            let pending = dir.join("part 1&2")?;
            let published = dir.join("final")?;
            let data: &[u8] = match scheme {
                "s3" | "s3a" => &large,
                _ => b"m7\x00\xff\r\n",
            };
            fs.write(&pending, data, WriteMode::NoOverwrite)?;
            let status = fs.stat(&pending)?;
            assert_eq!(status.path, pending);
            assert!(!status.is_dir);
            assert_eq!(status.len, data.len() as u64);
            assert_eq!(fs.list_status(&dir)?, [status]);
            assert_eq!(fs.read(&pending)?, data);
            fs.rename_atomic(&pending, &published, WriteMode::NoOverwrite)?;
            assert!(!fs.exists(&pending)?);
            let (reader, path) = registry.resolve(&published.to_string())?;
            assert_eq!(reader.read(&path)?, data);
            reader.delete(&path, false)?;
            assert!(!fs.exists(&published)?);
            assert!(fs.list_status(&dir)?.is_empty());
            fs.delete(&dir, false)?;
            assert!(!fs.exists(&dir)?);
        }

        let hdfs = servers.hdfs.requests();
        assert!(hdfs
            .iter()
            .any(|r| r.path == "/webhdfs/v1/hdfs/part 1&2" && r.query["op"] == "CREATE"));
        assert!(hdfs.iter().any(|r| r.path == "/datanode/hdfs/part 1&2"));
        for req in hdfs {
            assert_eq!(req.query["delegation"], DELEGATION_TOKEN);
            assert_eq!(req.headers["x-hadoop-delegation-token"], DELEGATION_TOKEN);
        }
        let s3 = servers.s3.requests();
        for scheme in ["s3", "s3a"] {
            check_multipart(&s3, &format!("/bucket/{scheme}/part 1&2"), &large);
        }
        for req in s3 {
            let auth = &req.headers["authorization"];
            let date = &req.headers["x-amz-date"];
            let (credential, rest) = auth.split_once(", SignedHeaders=").unwrap();
            let (signed, signature) = rest.split_once(", Signature=").unwrap();
            assert_eq!(
                credential,
                format!(
                    "AWS4-HMAC-SHA256 Credential=m7-access/{}/m7-test-1/s3/aws4_request",
                    &date[..8]
                )
            );
            for name in [
                "host",
                "x-amz-content-sha256",
                "x-amz-date",
                "x-amz-security-token",
            ] {
                assert!(signed.split(';').any(|header| header == name), "{auth}");
            }
            assert_eq!(signature.len(), 64);
            assert!(signature.bytes().all(|b| b.is_ascii_hexdigit()));
            assert_eq!(req.headers["x-amz-security-token"], "s3-session");
        }
        let oss = servers.oss.requests();
        assert!(oss
            .iter()
            .any(|r| r.headers.contains_key("x-oss-copy-source")));
        for req in oss {
            let signature = req.headers["authorization"]
                .strip_prefix("OSS m7-access:")
                .unwrap();
            assert_eq!(signature.len(), 28);
            assert!(req.headers["date"].ends_with(" GMT"));
            assert_eq!(req.headers["x-oss-security-token"], "oss-session");
        }
        Ok(())
    })
    .await
}

fn file_uri(handle: &StreamStateHandle) -> &str {
    let StreamStateHandle::File { path, .. } = handle else {
        panic!("expected remote file state");
    };
    path.as_path().to_str().unwrap()
}

fn check_checkpoint_publications(requests: &[RecordedRequest], state: &Path, metadata: &Path) {
    let mut published = Vec::new();
    for req in requests {
        if let Some(dst) = req.query.get("destination") {
            assert_eq!(req.query["op"], "RENAME");
            assert_eq!(req.query["renameoptions"], "NONE");
            assert!(req.path.ends_with(".tmp"));
            published.push(dst.as_str());
        } else if let Some(src) = req.headers.get("x-amz-copy-source") {
            assert_eq!(req.headers["if-none-match"], "*");
            assert!(src.ends_with(".tmp"));
            published.push(req.path.strip_prefix("/bucket").unwrap());
        } else if let Some(src) = req.headers.get("x-oss-copy-source") {
            assert_eq!(req.headers["x-oss-forbid-overwrite"], "true");
            assert!(src.ends_with(".tmp"));
            published.push(req.path.strip_prefix("/bucket").unwrap());
        }
    }
    assert_eq!(published, [state.path(), metadata.path()]);
}

#[tokio::test]
async fn remote_checkpoint_publishes_state_before_metadata_and_restores_by_uri() -> TestResult {
    with_remote_servers(|servers| {
        let registry = servers.registry()?;
        let recovery_registry = servers.registry()?;
        let descriptor = v1::ListStateDescriptor::new("orders", Arc::new(IntSerializer));
        let values = [42, -7, 0, i32::MAX];
        let operator = OperatorID::from_bytes([7; 16]);
        let subtask = SubtaskIndex(0);
        let id = 42;
        for (base, server) in [
            ("hdfs://namenode/checkpoints", &servers.hdfs),
            ("s3://bucket/checkpoints", &servers.s3),
            ("oss://bucket/checkpoints", &servers.oss),
        ] {
            let storage = FsCheckpointStorage::new(registry.clone(), base, None, 0, 1024)?;
            let access = storage.create_access();
            access.initialize_base_locations_for_checkpoint()?;
            let location = access.initialize_location_for_checkpoint(id)?;
            let coordinator = access.storage_location(id, &location)?;
            let worker = access.resolve_checkpoint_storage_location(id, &location)?;
            let pointer = format!("{base}/chk-{id}");
            let (fs, dir) = registry.resolve(&pointer)?;
            let metadata = dir.join("_metadata")?;

            let mut backend = DefaultOperatorStateBackend::default();
            let list = backend.get_list_state(&descriptor)?;
            list.update(values.to_vec())?;
            let frozen = backend.sync_prepare_resources(id)?;
            list.add(999)?; // This change belongs to the next checkpoint.
            let barrier = CheckpointBarrier {
                id,
                timestamp: 100,
                options: BarrierOptions::Aligned,
            };
            let SnapshotResult::Snapshot {
                job_manager_owned_snapshot: handle,
                ..
            } = tokio::runtime::Handle::current()
                .block_on(backend.async_snapshot(frozen, barrier, worker))?
            else {
                panic!("missing operator snapshot for {base}");
            };
            let state = Path::parse(file_uri(&handle.delegate))?;
            let state_bytes = fs.read(&state)?;
            assert_eq!(state_bytes.len() as u64, handle.delegate.state_size());
            let state_status = fs.stat(&state)?;
            assert_eq!(fs.list_status(&dir)?, [state_status.clone()]);
            assert!(!fs.exists(&metadata)?);

            let subtask_state = OperatorSubtaskState {
                managed_operator_state: vec![handle],
                ..Default::default()
            };
            let payload = CompletedCheckpointPayload {
                job_id: JobID::from_bytes([1; 16]),
                checkpoint_id: id,
                timestamp: 100,
                completion_timestamp: 110,
                operator_states: [(operator, [(subtask, subtask_state)].into())].into(),
            };
            let completed = coordinator.finalize_checkpoint(payload, CheckpointType::Checkpoint)?;
            assert_eq!(completed.external_pointer, pointer);
            assert_eq!(file_uri(&completed.metadata_handle), metadata.to_string());
            let metadata_bytes = encode_checkpoint_metadata(&completed)?;
            assert_eq!(fs.read(&metadata)?, metadata_bytes);
            assert_eq!(fs.list_status(&dir)?, [fs.stat(&metadata)?, state_status]);
            check_checkpoint_publications(&server.requests(), &state, &metadata);

            // Reopen using independent factories and only the persisted pointers.
            let fresh = FsCheckpointStorage::new(recovery_registry.clone(), base, None, 0, 1024)?;
            let resolved = fresh.create_access().resolve_checkpoint(&pointer)?;
            assert_eq!(file_uri(&resolved), metadata.to_string());
            assert_eq!(fresh.read_state_handle(&resolved)?.as_ref(), metadata_bytes);
            let (kind, restored) = fresh.restore_checkpoint(&metadata.to_string())?;
            assert_eq!(kind, CheckpointType::Checkpoint);
            assert_eq!(restored.job_id, completed.job_id);
            assert_eq!(restored.checkpoint_id, id);
            assert_eq!(restored.timestamp, 100);
            assert_eq!(restored.completion_timestamp, 110);
            assert_eq!(restored.external_pointer, pointer);
            let handles = restored.operator_states[&operator][&subtask]
                .managed_operator_state
                .clone();
            let StreamStateHandle::Inline(bytes) = &handles[0].delegate else {
                panic!("restore did not materialize state from {base}");
            };
            assert_eq!(bytes.as_ref(), state_bytes);
            let mut recovered =
                DefaultOperatorStateBackend::new(Arc::new(LocalFileSystem), handles)?;
            assert_eq!(recovered.get_list_state(&descriptor)?.get()?, values);
        }
        Ok(())
    })
    .await
}

fn table_changes() -> (Schema, Vec<RowData>) {
    use FieldValue::{BigInt, Boolean, Double, Null, Timestamp, VarBinary, VarChar};
    let schema = Schema::new(vec![
        Column::new("id", LogicalType::BigInt).not_null(),
        Column::new("name", LogicalType::VarChar),
        Column::new("payload", LogicalType::VarBinary),
        Column::new("active", LogicalType::Boolean),
        Column::new("amount", LogicalType::Double),
        Column::new("ts", LogicalType::Timestamp { precision: 3 }).not_null(),
    ])
    .with_primary_key(vec!["id".into()])
    .with_watermark_column("ts");
    let rows = vec![
        RowData::insert(vec![
            BigInt(-7),
            VarChar("杭州,\nM7".into()),
            VarBinary(vec![0, 128, 255]),
            Boolean(true),
            Double(-10.25),
            Timestamp(1_700_000_000_001),
        ]),
        RowData::with_kind(
            RowKind::UpdateBefore,
            vec![
                BigInt(42),
                Null,
                VarBinary(vec![]),
                Boolean(false),
                Null,
                Timestamp(0),
            ],
        ),
        RowData::with_kind(
            RowKind::UpdateAfter,
            vec![
                BigInt(42),
                VarChar(String::new()),
                Null,
                Boolean(true),
                Double(0.5),
                Timestamp(1),
            ],
        ),
        RowData::with_kind(
            RowKind::Delete,
            vec![
                BigInt(i64::MAX),
                VarChar("已删除".into()),
                VarBinary(vec![1]),
                Null,
                Double(0.0),
                Timestamp(-1),
            ],
        ),
    ];
    (schema, rows)
}

fn remote_bytes(
    registry: &FileSystemRegistry,
    uri: &str,
    encoded: Vec<u8>,
) -> FlinkResult<Vec<u8>> {
    let (writer, path) = registry.resolve(uri)?;
    writer.write_atomic(&path, &encoded, WriteMode::NoOverwrite)?;
    let (reader, path) = registry.resolve(uri)?;
    let stored = reader.read(&path)?;
    assert_eq!(stored, encoded, "{uri}");
    Ok(stored)
}

fn check_decoders(
    mut stored: Vec<u8>,
    rows: &[RowData],
    full: impl Fn(&[u8]) -> FlinkResult<Vec<RowData>>,
    projected: impl Fn(&[u8]) -> FlinkResult<Vec<RowData>>,
) -> FlinkResult<()> {
    let expected: Vec<_> = rows
        .iter()
        .map(|row| RowData::with_kind(row.kind, vec![row.fields[2].clone(), row.fields[0].clone()]))
        .collect();
    assert_eq!(full(&stored)?, rows);
    assert_eq!(projected(&stored)?, expected);

    // Poison only the skipped UTF-8 field in the local copy. A decoder that
    // materializes every column before projecting would fail both reads.
    if let Some(name) = rows[0].fields[1].as_str().filter(|s| !s.is_empty()) {
        let offset = stored
            .windows(name.len())
            .position(|w| w == name.as_bytes())
            .unwrap();
        stored[offset] = 0xff;
        assert!(full(&stored).is_err());
        assert_eq!(projected(&stored)?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn remote_parquet_orc_avro_and_protobuf_preserve_rows_and_push_down_projection() -> TestResult
{
    with_remote_servers(|servers| {
        let registry = servers.registry()?;
        let (schema, rows) = table_changes();
        assert_eq!(ParquetSchema::from_schema(&schema).to_schema(), schema);
        assert_eq!(OrcTypeDescription::from_schema(&schema).to_schema(), schema);
        let avro_json = AvroSchema::from_schema(&schema).to_json()?;
        assert_eq!(AvroSchema::from_json(&avro_json)?.to_schema(), schema);
        assert_eq!(
            PbMessageDescriptor::from_schema(&schema).to_schema(),
            schema
        );

        let mut parquet =
            ParquetBulkWriter::new(schema.clone(), ParquetFormatOptions { row_group_size: 2 });
        let mut orc = OrcBulkWriter::new(schema.clone(), OrcFormatOptions { stripe_size: 2 });
        let mut container = AvroBulkWriter::new(schema.clone())?;
        for row in &rows {
            parquet.write(row)?;
            orc.write(row)?;
            container.write(row)?;
        }
        let columns = ["payload", "id"];
        let parquet_reader = ParquetColumnarRowInputFormat::new(schema.clone());
        let parquet_projection =
            ParquetColumnarRowInputFormat::new(schema.clone()).with_projected_columns(&columns)?;
        let stored = remote_bytes(&registry, "s3://bucket/rows.parquet", parquet.finish()?)?;
        assert_eq!(parquet_reader.read_batches(&stored)?.len(), 2);
        check_decoders(
            stored,
            &rows,
            |b| parquet_reader.read(b),
            |b| parquet_projection.read(b),
        )?;

        let orc_reader = OrcColumnarRowInputFormat::new(schema.clone());
        let orc_projection =
            OrcColumnarRowInputFormat::new(schema.clone()).with_projection(vec![2, 0])?;
        let stored = remote_bytes(&registry, "s3a://bucket/rows.orc", orc.finish()?)?;
        assert_eq!(orc_reader.read_batches(&stored)?.len(), 2);
        check_decoders(
            stored,
            &rows,
            |b| orc_reader.read(b),
            |b| orc_projection.read(b),
        )?;

        let stored = remote_bytes(&registry, "hdfs://namenode/rows.avro", container.finish())?;
        assert_eq!(AvroContainerReader::read(&stored)?, rows);

        // Avro and Protobuf expose projection on individual messages.
        let avro = AvroRowDataSerializationSchema::new(schema.clone());
        let avro_reader = AvroRowDataDeserializationSchema::new(schema.clone());
        let avro_projection = AvroRowDataDeserializationSchema::new(schema.clone())
            .with_projected_columns(&columns)?;
        let pb = PbRowDataSerializationSchema::new(schema.clone());
        let pb_reader = PbRowDataDeserializationSchema::new(schema.clone());
        let pb_projection =
            PbRowDataDeserializationSchema::new(schema).with_projection(vec![2, 0])?;
        for (index, row) in rows.iter().enumerate() {
            let avro_uri = format!("hdfs://namenode/row-{index}.avro");
            check_decoders(
                remote_bytes(&registry, &avro_uri, avro.serialize(row)?)?,
                std::slice::from_ref(row),
                |b| Ok(vec![avro_reader.deserialize(b)?]),
                |b| Ok(vec![avro_projection.deserialize(b)?]),
            )?;
            let pb_uri = format!("oss://bucket/row-{index}.pb");
            check_decoders(
                remote_bytes(&registry, &pb_uri, pb.serialize(row)?)?,
                std::slice::from_ref(row),
                |b| Ok(vec![pb_reader.deserialize(b)?]),
                |b| Ok(vec![pb_projection.deserialize(b)?]),
            )?;
        }
        Ok(())
    })
    .await
}

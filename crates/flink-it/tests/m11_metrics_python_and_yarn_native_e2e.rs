//! M11 loopback interoperability. No daemon, external cluster or network credentials required.
#[cfg(test)]
#[path = "../../flink-yarn/tests/hrpc/server.rs"]
mod server;

#[cfg(test)]
mod metrics {
    use flink_metrics::*;
    use serde_json::{json, Value};
    use std::{
        sync::{atomic::AtomicI64, Arc},
        time::Duration,
    };
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::{TcpListener, TcpStream, UdpSocket},
        time::timeout,
    };

    const LOCAL: &str = "127.0.0.1:0";

    async fn collect(listener: TcpListener) -> Value {
        let mut http = BufReader::new(listener.accept().await.unwrap().0);
        let mut head = String::new();
        while !head.ends_with("\r\n\r\n") {
            assert_ne!(http.read_line(&mut head).await.unwrap(), 0);
        }
        assert!(head.starts_with("POST /v1/metrics HTTP/1.1\r\n"));
        assert!(head.lines().any(|s| s == "X-Tenant: m11"));
        assert!(head.lines().any(|s| s == "Content-Type: application/json"));
        let len = head
            .lines()
            .find_map(|s| s.strip_prefix("Content-Length: "))
            .unwrap();
        let mut body = vec![0; len.parse().unwrap()];
        http.read_exact(&mut body).await.unwrap();
        let payload = serde_json::from_slice(&body).unwrap();
        http.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
            .await
            .unwrap();
        payload
    }

    fn million_samples() -> (Arc<HdrHistogram>, Arc<TDigestHistogram>) {
        let hdr = Arc::new(HdrHistogram::default());
        let digest = Arc::new(TDigestHistogram::default());
        // Coprime stride permutes every rank exactly once. The monotone transform
        // gives the exact nearest-rank quantile without sorting a million values.
        let latency = |rank: i64| 100 + rank * rank / 1_000_000;
        for i in 0..1_000_000_i64 {
            let value = latency(1 + (104_729 * i) % 1_000_000);
            hdr.update(value);
            digest.update(value);
        }
        for (name, snap) in [("HDR", hdr.snapshot()), ("TDigest", digest.snapshot())] {
            assert_eq!(snap.count, 1_000_000);
            for rank in [500_000, 950_000, 990_000, 999_000] {
                let q = rank as f64 / 1_000_000.0;
                let exact = latency(rank) as f64;
                let estimate = snap.get_quantile(q).unwrap();
                let error = (estimate - exact).abs() / exact;
                println!(
                    "{name} n={} q={q} exact={exact} estimate={estimate:.3} error={:.6}%",
                    snap.count,
                    error * 100.0
                );
                assert!(error < 0.01, "{name} q={q} error={error}");
            }
        }
        (hdr, digest)
    }

    #[tokio::test]
    async fn metrics_multi_reporters_and_one_million_sample_histogram_accuracy_e2e(
    ) -> rh_common_error::Result<()> {
        let (hdr, digest) = million_samples();
        let registry = Arc::new(MetricsRegistry::new());
        let labels = Labels::from([("job".into(), "m11".into())]);
        registry.register_with_labels(
            &["task"],
            "rows",
            labels,
            Metric::Counter(Arc::new(AtomicI64::new(42))),
        )?;
        registry.register(&["task"], "load", Metric::Gauge(Arc::new(|| 0.75)))?;
        registry.register_histogram(&["task"], "hdr_ms", hdr)?;
        registry.register_histogram(&["task"], "digest_ms", digest)?;
        let exporter = PrometheusHttpExporter::bind(
            PrometheusExporterConfig {
                port: 0,
                ..Default::default()
            },
            registry.clone(),
        )
        .await?;
        let listener = TcpListener::bind(LOCAL).await?;
        let udp = UdpSocket::bind(LOCAL).await?;
        let otlp = OpenTelemetryReporter::new(OpenTelemetryReporterConfig {
            endpoint: format!("http://{}/v1/metrics", listener.local_addr()?),
            headers: Labels::from([("X-Tenant".into(), "m11".into())]),
            ..Default::default()
        })?;
        let stats = StatsDReporter::new(StatsDReporterConfig {
            port: udp.local_addr()?.port(),
            ..Default::default()
        })?;
        let jmx = JmxReporter::default();
        let snapshot = registry.snapshot();
        jmx.report(&snapshot)?;
        let tree = jmx.server();
        let object = "org.apache.flink.task:job=m11,name=rows";
        assert_eq!(tree.query("org.apache.flink.task:*")?.len(), 4);
        assert_eq!(
            tree.get(object).unwrap().attributes["Count"],
            JmxAttributeValue::Long(42)
        );
        assert!(tree.snapshot_json()["beans"]
            .as_array()
            .unwrap()
            .contains(&json!({
                "object_name":object, "mbean_type":"Counter", "attributes":{"Count":42}
            })));

        timeout(Duration::from_secs(10), async {
            let addr = exporter.local_addr();
            assert!(addr.ip().is_loopback());
            let mut tcp = TcpStream::connect(addr).await?;
            tcp.write_all(format!("GET /metrics HTTP/1.1\r\nHost: {addr}\r\n\r\n").as_bytes())
                .await?;
            let mut body = String::new();
            tcp.read_to_string(&mut body).await?;
            assert!(body.starts_with("HTTP/1.1 200 OK\r\n"));
            assert!(body.contains("task_rows{job=\"m11\"} 42\n"));
            assert!(body.contains("task_hdr_ms_count 1000000\n"));

            let (sent, payload, datagrams) = tokio::join!(
                otlp.flush(&snapshot),
                collect(listener),
                stats.flush(&snapshot)
            );
            sent?;
            datagrams?;
            let items = payload["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
                .as_array()
                .unwrap();
            let metric = |name: &str| items.iter().find(|v| v["name"] == name).unwrap();
            let point = &metric("task.rows")["sum"]["dataPoints"][0];
            assert_eq!(point["asInt"], "42");
            assert!(point["attributes"]
                .as_array()
                .unwrap()
                .contains(&json!({"key":"job","value":{"stringValue":"m11"}})));
            assert_eq!(
                metric("task.digest_ms")["summary"]["dataPoints"][0]["count"],
                "1000000"
            );

            let mut buf = [0; 2048];
            let n = udp.recv(&mut buf).await?;
            let lines: Vec<_> = std::str::from_utf8(&buf[..n]).unwrap().lines().collect();
            assert!(lines.contains(&"task.rows:42|c|#job:m11"));
            assert!(lines.contains(&"task.load:0.75|g"));
            assert!(lines.contains(&"task.hdr_ms.count:1000000|g"));
            // Production exports histogram percentiles as gauges. Exercise the
            // classic timer wire format separately with the measured p99.
            let p99 = lines
                .iter()
                .find_map(|s| s.strip_prefix("task.hdr_ms.p99:"))
                .unwrap()
                .strip_suffix("|g")
                .unwrap();
            let timer = UdpSocket::bind(LOCAL).await?;
            timer
                .send_to(format!("task.p99:{p99}|ms").as_bytes(), udp.local_addr()?)
                .await?;
            let n = udp.recv(&mut buf).await?;
            let ms = std::str::from_utf8(&buf[..n])
                .unwrap()
                .strip_prefix("task.p99:")
                .unwrap()
                .strip_suffix("|ms")
                .unwrap()
                .parse::<f64>()
                .unwrap();
            assert!((ms / 980_200.0 - 1.0).abs() < 0.01);
            exporter.shutdown().await
        })
        .await
        .expect("reporter deadline")
    }
}

// flink-it has no direct flink-python dependency. Build the workspace library
// with its locked dependencies and link this file's non-test entry point to it.
#[cfg(test)]
#[test]
fn python_worker_pool_reuse_and_sigkill_self_healing_e2e() -> std::io::Result<()> {
    use std::{fs, path::Path, process::Command};
    const TARGET: &str = "/tmp/flink-m11s3-it-target";
    const TOOLCHAIN: &str = "+1.85.1-x86_64-unknown-linux-gnu";
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let status = Command::new("/home/box/.cargo/bin/cargo")
        .current_dir(root)
        .args([
            TOOLCHAIN,
            "build",
            "--locked",
            "--offline",
            "--lib",
            "-p",
            "flink-python",
            "-p",
            "flink-table-common",
            "-p",
            "tokio",
            "--target-dir",
            TARGET,
        ])
        .status()?;
    assert!(status.success());
    let bin = Path::new(TARGET).join(format!("pool-{}", flink_core::JobID::new()));
    let mut rustc = Command::new("/home/box/.cargo/bin/rustc");
    rustc.args([
        TOOLCHAIN,
        "--edition=2021",
        "-Dwarnings",
        "-L",
        &format!("dependency={TARGET}/debug/deps"),
    ]);
    for name in ["flink_python", "flink_table_common", "tokio"] {
        rustc.args(["--extern", &format!("{name}={TARGET}/debug/lib{name}.rlib")]);
    }
    let status = rustc
        .arg(root.join("tests/m11_metrics_python_and_yarn_native_e2e.rs"))
        .arg("-o")
        .arg(&bin)
        .status()?;
    assert!(status.success());
    let result = Command::new(&bin).status();
    fs::remove_file(bin)?;
    assert!(result?.success(), "Python pool integration failed");
    Ok(())
}

#[cfg(not(test))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use flink_python::{
        PythonConfigOptions, PythonEnvManager, PythonFunctionKind as Kind,
        PythonFunctionRunner as Runner, PythonUdfDescriptor, PythonWorkerPool,
        PythonWorkerPoolConfig,
    };
    use flink_table_common::{FieldValue::Int, LogicalType, RowData};
    use std::{fs, process::Command};
    let fixture = PythonEnvManager::open(&PythonConfigOptions::default())?;
    let source = fixture.spec().working_dir.join("job.py");
    fs::write(
        &source,
        r#"
import os
def double(n):
    return 2 * n
def pid(n):
    return os.getpid()
def expand(n):
    yield os.getpid(), n
    yield os.getpid(), -n
class Sum:
    def create_accumulator(self):
        return 0
    def accumulate(self, acc, n):
        return acc + n
    def get_value(self, acc):
        return os.getpid() + acc
"#,
    )?;
    let pool = PythonWorkerPool::new(
        PythonConfigOptions {
            executable: "python3".into(),
            files: vec![source.display().to_string()],
            ..Default::default()
        },
        PythonWorkerPoolConfig {
            max_workers: 1,
            ..Default::default()
        },
    )
    .await?;
    let udf = |name: &str, kind| {
        PythonUdfDescriptor::new(
            name,
            "job",
            name,
            kind,
            vec![LogicalType::Int],
            LogicalType::Int,
        )
    };
    let double = udf("double", Kind::ScalarFunction);
    let pid = udf("pid", Kind::ScalarFunction);
    let expand =
        udf("expand", Kind::TableFunction).with_table_output(vec![LogicalType::Int; 2], false)?;
    let sum = udf("Sum", Kind::AggregateFunction);
    let row = |n| RowData::insert(vec![Int(n)]);
    let old = pool.acquire().await?.pid() as i32;
    assert!(old > 1);
    for n in 1..=3 {
        assert_eq!(
            Runner::execute_udf_pooled(&pool, &pid, &[row(n)]).await?,
            [row(old)]
        );
        assert_eq!(
            Runner::execute_udf_pooled(&pool, &double, &[row(n)]).await?,
            [row(2 * n)]
        );
        assert_eq!(
            Runner::execute_udtf_pooled(&pool, &expand, &[row(n)]).await?,
            [n, -n].map(|v| RowData::insert(vec![Int(old), Int(v)]))
        );
        assert_eq!(
            Runner::execute_udaf_pooled(&pool, &sum, &[row(n), row(5)]).await?,
            Int(old + n + 5)
        );
    }
    assert_eq!(pool.metrics().total_spawned, 1);
    assert!(pool.metrics().total_reused >= 12);
    assert!(Command::new("kill")
        .args(["-9", &old.to_string()])
        .status()?
        .success());
    assert_eq!(
        Runner::execute_udf_pooled(&pool, &double, &[row(21)]).await?,
        [row(42)]
    );
    let new = pool.acquire().await?.pid() as i32;
    assert_ne!(new, old);
    assert_eq!(
        Runner::execute_udf_pooled(&pool, &pid, &[row(0)]).await?,
        [row(new)]
    );
    let m = pool.metrics();
    assert_eq!(
        (m.total_spawned, m.total_crashes, m.total_restarts),
        (2, 1, 1)
    );
    pool.shutdown().await?;
    drop(pool);
    for id in [old, new] {
        let check = Command::new("kill")
            .args(["-0", &id.to_string()])
            .output()?;
        assert!(!check.status.success(), "worker {id} survived shutdown");
    }
    println!("python3 SIGKILL {old} -> {new}, 21 * 2 = 42, both reaped");
    Ok(())
}

#[cfg(test)]
mod yarn {
    use super::server::{identity, listen, Peer};
    use flink_filesystems::{
        FileSystem, HadoopFileSystem, Path, TlsConfig, WebHdfsConfig, WriteMode,
    };
    use flink_yarn::{
        ipc::*, AMRMClient, ApplicationId, ContainerId, ContainerLaunchContextBuilder,
        ContainerRequest, HttpYarnClient, NativeYarnAmrmClient, ResourceSpec,
        StaticDelegationTokenProvider, YarnApplicationState, YarnClient, YarnClientTransportConfig,
        YarnIpcConfig, YarnNodeManagerClient, YarnSecurityConfig, YarnTlsConfig,
    };
    use std::{
        io::{BufRead, BufReader},
        process::{Child, Command, Stdio},
        sync::Arc,
        time::Duration,
    };

    const CA: &[u8] = include_bytes!("../../flink-filesystems/tests/tls/ca.pem");
    const TOKEN: &str = "dt+/=";
    const APP: ApplicationId = ApplicationId::new(123, 7);
    const ID: ContainerId = ContainerId {
        application_id: APP,
        attempt: 1,
        sequence: 2,
    };

    // Python's standard TLS server uses the same loopback fixtures as WebHDFS.
    // Each service has a separate listener, and each hop performs a handshake.
    const HTTPS: &str = r#"
import http.client, signal, socket, ssl
signal.alarm(20)
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.load_cert_chain('server.pem','server-key.pem')
nn, dn, rm = [socket.create_server(('127.0.0.1', 0)) for _ in range(3)]
def url(s):
    return 'https://127.0.0.1:%d' % s.getsockname()[1]
print(url(nn), url(rm), flush=True)

def serve(server, method, target, response=b'', code=200, location=None):
    with ctx.wrap_socket(server.accept()[0], server_side=True) as conn:
        stream = conn.makefile('rb')
        query = '&' if '?' in target else '?'
        expected = method+' '+target+query+'delegation=dt%2B%2F%3D HTTP/1.1'
        line = stream.readline().decode().strip()
        assert line == expected, (line, expected)
        headers = http.client.parse_headers(stream)
        assert headers.get('X-Hadoop-Delegation-Token') == (None if server is dn else 'dt+/=')
        extra = ''
        body = b''
        if location:
            extra = 'Location: '+url(dn)+location+'\r\n'
            code = 307
        else:
            if headers.get('Expect') == '100-continue':
                conn.sendall(b'HTTP/1.1 100 Continue\r\n\r\n')
            body = stream.read(int(headers['Content-Length']))
        head = f'HTTP/1.1 {code} Mock\r\n{extra}Content-Length: {len(response)}\r\nConnection: close\r\n\r\n'
        conn.sendall(head.encode()+response)
        stream.close()
        return body

base = '/webhdfs/v1/m11?op='
serve(nn,'PUT',base+'CREATE&overwrite=false',location='/upload?op=CREATE')
data = serve(dn,'PUT','/upload?op=CREATE',code=201)
assert data == b'\x00m11\xff'
serve(nn,'GET',base+'OPEN',location='/download?op=OPEN')
serve(dn,'GET','/download?op=OPEN',data)
serve(nn,'GET',base+'GETFILESTATUS',b'{"FileStatus":{"type":"FILE","length":5,"modificationTime":123}}')
serve(nn,'DELETE',base+'DELETE&recursive=false',b'{"boolean":true}')
serve(rm,'POST','/ws/v1/cluster/apps/new-application',b'{"application-id":"application_123_0007"}')
"#;
    struct HttpsPeer(Child);
    impl Drop for HttpsPeer {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    async fn https() -> rh_common_error::Result<ApplicationId> {
        let mut peer = HttpsPeer(
            Command::new("python3")
                .args(["-I", "-B", "-c", HTTPS])
                .current_dir(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/../flink-filesystems/tests/tls"
                ))
                .stdout(Stdio::piped())
                .spawn()?,
        );
        let mut ready = String::new();
        BufReader::new(peer.0.stdout.take().unwrap()).read_line(&mut ready)?;
        let (nn, rm) = ready.trim().split_once(' ').expect("TLS listeners");
        let fs = HadoopFileSystem::with_tls(
            WebHdfsConfig {
                endpoint: nn.into(),
                delegation_token: Some(TOKEN.into()),
                connect_timeout_ms: 3000,
                read_timeout_ms: 3000,
                ..Default::default()
            },
            TlsConfig {
                ca_pem: Some(CA.into()),
                ..Default::default()
            },
        )?;
        let path = Path::parse("hdfs://cluster/m11")?;
        let bytes = b"\0m11\xff";
        fs.write(&path, bytes, WriteMode::NoOverwrite)?;
        assert_eq!(fs.read(&path)?, bytes);
        let stat = fs.stat(&path)?;
        assert_eq!(stat.path, path);
        assert_eq!((stat.len, stat.modified_time_ms), (5, 123));
        fs.delete(&path, false)?;
        let client = HttpYarnClient::new(YarnClientTransportConfig {
            rm_endpoints: vec![rm.into()],
            max_retries: 0,
            connect_timeout_ms: 3000,
            read_timeout_ms: 3000,
            ..Default::default()
        })?
        .with_tls(YarnTlsConfig {
            ca_pem: Some(CA.into()),
            ..Default::default()
        })?
        .with_token_provider(Arc::new(StaticDelegationTokenProvider::new(
            YarnSecurityConfig {
                delegation_token: Some(TOKEN.into()),
                ..Default::default()
            },
        )));
        let app = client.create_application().await?;
        assert_eq!(app, APP);
        assert!(peer.0.wait()?.success());
        Ok(app)
    }

    async fn lifecycle(app: ApplicationId) -> rh_common_error::Result<()> {
        let (rm, scheduler_address) = listen().await;
        let (nm, node) = listen().await;
        let port = nm.local_addr()?.port();
        let id: ContainerIdProto = ID.try_into()?;
        let mock = tokio::spawn(async move {
            let mut am =
                Peer::accept(rm, "org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB").await;
            let reg: RegisterApplicationMasterRequestProto =
                am.call(0, "registerApplicationMaster").await;
            assert_eq!(reg.host.as_deref(), Some("am"));
            assert_eq!(reg.rpc_port, Some(6123));
            am.reply(
                0,
                &apache::RegisterApplicationMasterResponseProto::default(),
            )
            .await;
            let ask: apache::AllocateRequestProto = am.call(1, "allocate").await;
            assert_eq!(ask.response_id, Some(0));
            assert_eq!(ask.ask.len(), 1);
            let request = &ask.ask[0];
            assert_eq!(request.num_containers, Some(1));
            assert_eq!(
                request.capability,
                Some(ResourceProto {
                    memory: Some(1024),
                    virtual_cores: Some(1)
                })
            );
            let token = TokenProto {
                identifier: vec![1, 2],
                password: vec![3, 4],
                kind: "ContainerToken".into(),
                service: "nm".into(),
            };
            am.reply(
                1,
                &apache::AllocateResponseProto {
                    response_id: Some(1),
                    allocated_containers: vec![ContainerProto {
                        id: Some(id.clone()),
                        node_id: Some(NodeIdProto {
                            host: Some("127.0.0.1".into()),
                            port: Some(port.into()),
                        }),
                        resource: request.capability.clone(),
                        priority: request.priority.clone(),
                        container_token: Some(token.clone()),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            )
            .await;
            let mut worker = Peer::accept(
                nm,
                "org.apache.hadoop.yarn.api.ContainerManagementProtocolPB",
            )
            .await;
            let start: StartContainersRequestProto = worker.call(0, "startContainers").await;
            assert_eq!(start.start_container_request.len(), 1);
            let launch = &start.start_container_request[0];
            assert_eq!(launch.container_token.as_ref(), Some(&token));
            assert_eq!(
                launch.container_launch_context.as_ref().unwrap().command,
                ["./bin/tm"]
            );
            worker
                .reply(
                    0,
                    &StartContainersResponseProto {
                        succeeded_requests: vec![id.clone()],
                        ..Default::default()
                    },
                )
                .await;
            let beat: apache::AllocateRequestProto = am.call(2, "allocate").await;
            assert_eq!(beat.response_id, Some(1));
            assert!(beat.ask.is_empty() && beat.release.is_empty());
            am.reply(
                2,
                &apache::AllocateResponseProto {
                    response_id: Some(2),
                    ..Default::default()
                },
            )
            .await;
            let stop: StopContainersRequestProto = worker.call(1, "stopContainers").await;
            assert_eq!(stop.container_id, [id.clone()]);
            worker
                .reply(
                    1,
                    &StopContainersResponseProto {
                        succeeded_requests: vec![id],
                        ..Default::default()
                    },
                )
                .await;
            let finish: FinishApplicationMasterRequestProto =
                am.call(3, "finishApplicationMaster").await;
            assert_eq!(
                finish.final_application_status,
                Some(FinalApplicationStatusProto::AppSucceeded)
            );
            am.reply(
                3,
                &FinishApplicationMasterResponseProto {
                    is_unregistered: Some(true),
                },
            )
            .await;
            worker.eof().await;
            am.eof().await;
        });
        let am = NativeYarnAmrmClient::connect(YarnIpcConfig {
            scheduler_address,
            am_host: "am".into(),
            am_rpc_port: 6123,
            rpc: identity(),
        })
        .await?;
        let nm = am.node_manager_client();
        am.register_application_master(app, "https://am:8081")
            .await?;
        let resource = ResourceSpec::new(1024, 1);
        am.request_container(
            app,
            ContainerRequest {
                request_id: 42,
                resource,
                node_label: None,
            },
        )
        .await?;
        let grants = am.allocate(app).await?.allocated_containers;
        assert_eq!(grants.len(), 1);
        let grant = &grants[0];
        assert_eq!(
            (grant.id, grant.request_id, grant.resource),
            (ID, 42, resource)
        );
        assert_eq!(grant.node_id, node);
        nm.start_container(
            grant,
            ContainerLaunchContextBuilder::new("./bin/tm").build()?,
        )
        .await?;
        let beat = am.allocate(app).await?;
        assert!(beat.allocated_containers.is_empty() && beat.completed_containers.is_empty());
        nm.stop_container(grant.id, &grant.node_id).await?;
        am.unregister_application_master(app, YarnApplicationState::Finished, "done")
            .await?;
        am.shutdown().await;
        mock.await.unwrap();
        println!("HTTPS WebHDFS 2 redirects + RM {app}, hrpc v9 register/allocate/start/allocate/stop/finish {ID}");
        Ok(())
    }

    #[tokio::test]
    async fn webhdfs_https_and_yarn_native_hrpc_v9_lifecycle_e2e() -> rh_common_error::Result<()> {
        let app = https().await?;
        tokio::time::timeout(Duration::from_secs(15), lifecycle(app))
            .await
            .expect("hrpc deadline")
    }
}

#[cfg(test)]
mod secure_yarn {
    use super::server::{identity, listen};
    use flink_filesystems::crypto::{base64, hex};
    use flink_yarn::{
        ipc::*, AMRMClient, ApplicationId, ContainerId, ContainerLaunchContextBuilder,
        ContainerRequest, DelegationToken, HadoopCredentials, NativeYarnAmrmClient, ResourceSpec,
        YarnIpcConfig, YarnNodeManagerClient,
    };
    use rh_common_error::{ErrorCode, Result};
    use std::{process::Command, sync::Arc, time::Duration};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        time::timeout,
    };

    const APP: ApplicationId = ApplicationId::new(456, 11);
    const WORKER: ContainerId = ContainerId {
        application_id: APP,
        attempt: 1,
        sequence: 7,
    };
    const AM: &str = "org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB";
    const NM: &str = "org.apache.hadoop.yarn.api.ContainerManagementProtocolPB";

    fn token(service: &str) -> DelegationToken {
        DelegationToken {
            identifier: [service.as_bytes(), &[0, 255]].concat(),
            password: [b"test-secret\x80".as_slice(), service.as_bytes()].concat(),
            kind: format!("{service}Token"),
            service: service.into(),
        }
    }

    fn auth(
        service: &str,
        qop: SaslQop,
        credentials: &HadoopCredentials,
    ) -> Result<HrpcAuthConfig> {
        if qop == SaslQop::AuthInt {
            return HrpcAuthConfig::from_credentials(credentials, service, qop);
        }
        Ok(HrpcAuthConfig::kerberos(
            KerberosConfig {
                principal: "alice@EXAMPLE.ORG".into(),
                realm: "EXAMPLE.ORG".into(),
                service_principal: format!("{service}/localhost@EXAMPLE.ORG"),
                credential: KerberosCredential::Ticket(format!("init-{service}").into_bytes()),
                provider: Arc::new(TokenGssapiProvider::new(
                    format!("accept-{service}").into_bytes(),
                    session_key(service),
                )),
            },
            qop,
        ))
    }

    fn session_key(service: &str) -> [u8; 16] {
        match service {
            "AMRM" => [0x51; 16],
            "NM" => [0x72; 16],
            _ => unreachable!(),
        }
    }

    fn take<M: ProtoMessage>(buf: &mut &[u8]) -> M {
        let (message, used) = M::decode_delimited(buf).unwrap();
        *buf = &buf[used..];
        message
    }

    fn response(id: i32, message: &impl ProtoMessage) -> Vec<u8> {
        let mut bytes = vec![0; 4];
        RpcResponseHeaderProto {
            call_id: id as u32,
            status: RpcStatusProto::Success,
            ..Default::default()
        }
        .encode_delimited(&mut bytes);
        message.encode_delimited(&mut bytes);
        let len = (bytes.len() - 4) as u32;
        bytes[..4].copy_from_slice(&len.to_be_bytes());
        bytes
    }

    async fn receive(socket: &mut TcpStream, expected: SaslState) -> Result<RpcSaslProto> {
        let len = socket.read_u32().await? as usize;
        assert!((1..=1 << 20).contains(&len));
        let mut frame = vec![0; len];
        socket.read_exact(&mut frame).await?;
        let mut buf = frame.as_slice();
        let header: RpcRequestHeaderProto = take(&mut buf);
        assert_eq!(header.call_id, SASL_CALL_ID);
        assert!(header.client_id.is_empty());
        assert_eq!(header.retry_count(), -1);
        assert_eq!(header.rpc_kind, Some(RpcKindProto::RpcProtocolBuffer));
        assert_eq!(header.rpc_op, Some(OperationProto::RpcFinalPacket));
        let msg: RpcSaslProto = take(&mut buf);
        assert!(buf.is_empty());
        assert_eq!(msg.version(), 0);
        assert_eq!(msg.state, expected);
        if expected != SaslState::Initiate {
            assert!(msg.auths.is_empty());
        }
        Ok(msg)
    }

    async fn send(socket: &mut TcpStream, state: SaslState, token: Option<Vec<u8>>) -> Result<()> {
        let msg = RpcSaslProto {
            state,
            token,
            ..Default::default()
        };
        socket.write_all(&response(SASL_CALL_ID, &msg)).await?;
        Ok(())
    }

    async fn challenge(socket: &mut TcpStream, bytes: Vec<u8>) -> Result<Vec<u8>> {
        send(socket, SaslState::Challenge, Some(bytes)).await?;
        Ok(receive(socket, SaslState::Response).await?.token.unwrap())
    }

    // Use hashlib as an independent reference for the test peer's key derivation.
    fn derive(script: &str, args: &[&str]) -> Result<Vec<u8>> {
        let output = Command::new("python3")
            .args(["-I", "-S", "-B", "-c", script])
            .args(args)
            .output()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(output.stdout)
    }

    async fn digest(socket: &mut TcpStream, service: &str) -> Result<SaslSecurityLayer> {
        let reply = challenge(
            socket,
            br#"realm="default",nonce="m11",qop="auth,auth-int",algorithm=md5-sess,charset=utf-8"#
                .to_vec(),
        )
        .await?;
        let t = token(service);
        let proof = derive(
            r#"
import sys
from hashlib import md5
from urllib.request import parse_http_list, parse_keqv_list

user, password, response = sys.argv[1:]
fields = parse_keqv_list(parse_http_list(response))
assert fields['username'] == user and password not in response
assert fields['realm'] == 'default' and fields['nonce'] == 'm11'
assert fields['digest-uri'] == '/default' and fields['nc'] == '00000001'
assert fields['qop'] == 'auth-int' and 'cipher' not in fields
cnonce = fields['cnonce']
assert cnonce
secret = md5(f'{user}:default:{password}'.encode()).digest()
key = md5(secret + f':m11:{cnonce}'.encode()).digest()
def proof(method):
    a2 = md5(f'{method}:/default:{"0"*32}'.encode()).hexdigest()
    return md5(f'{key.hex()}:m11:00000001:{cnonce}:auth-int:{a2}'.encode()).hexdigest()
assert fields['response'] == proof('AUTHENTICATE')
sys.stdout.buffer.write(key + ('rspauth=' + proof('')).encode())
"#,
            &[
                &base64(&t.identifier),
                &base64(&t.password),
                std::str::from_utf8(&reply).unwrap(),
            ],
        )?;
        let (key, rspauth) = proof.split_at(16);
        assert!(challenge(socket, rspauth.to_vec()).await?.is_empty());
        Ok(SaslSecurityLayer::digest_server(
            SaslQop::AuthInt,
            key.try_into().unwrap(),
        ))
    }

    // TokenGssapiProvider uses RFC 2831 records. RFC 4752 signs the layer
    // choice at sequence zero, then seals only subsequent data and MACs.
    // Keep the public server signer alive across that transition and maintain
    // independent RC4 streams for the two directions of this fixture.
    struct Seal {
        state: [u8; 256],
        i: u8,
        j: u8,
    }

    impl Seal {
        fn new(key: &[u8]) -> Self {
            assert_eq!(key.len(), 16);
            let mut state = std::array::from_fn(|i| i as u8);
            let mut j = 0u8;
            for i in 0..256 {
                j = j.wrapping_add(state[i]).wrapping_add(key[i % 16]);
                state.swap(i, j as usize);
            }
            Self { state, i: 0, j: 0 }
        }

        fn apply(&mut self, record: &mut [u8]) {
            let body = record.len() - 6; // Type and sequence remain clear.
            for byte in &mut record[..body] {
                self.i = self.i.wrapping_add(1);
                let i = self.i as usize;
                self.j = self.j.wrapping_add(self.state[i]);
                let j = self.j as usize;
                self.state.swap(i, j);
                *byte ^= self.state[self.state[i].wrapping_add(self.state[j]) as usize];
            }
        }
    }

    async fn gssapi(
        socket: &mut TcpStream,
        service: &str,
    ) -> Result<(SaslSecurityLayer, [Seal; 2])> {
        assert!(challenge(socket, format!("accept-{service}").into_bytes())
            .await?
            .is_empty());
        let key = session_key(service);
        let mut signed = SaslSecurityLayer::digest_server(SaslQop::AuthInt, key);
        let choice = challenge(socket, signed.wrap(&[7, 1, 0, 0])?).await?;
        assert_eq!(signed.unwrap(&choice)?, [4, 1, 0, 0]); // auth-conf, 64 KiB
        let keys = derive(
            r#"
import sys
from hashlib import md5
for direction in ('client-to-server', 'server-to-client'):
    magic = f'Digest H(A1) to {direction} sealing key magic constant'
    sys.stdout.buffer.write(md5(bytes.fromhex(sys.argv[1]) + magic.encode()).digest())
"#,
            &[&hex(&key)],
        )?;
        Ok((signed, [Seal::new(&keys[..16]), Seal::new(&keys[16..])]))
    }

    struct Peer {
        socket: TcpStream,
        protocol: &'static str,
        client_id: Vec<u8>,
        signer: SaslSecurityLayer,
        seals: Option<[Seal; 2]>,
    }

    impl Peer {
        async fn accept(
            listener: TcpListener,
            service: &str,
            protocol: &'static str,
            qop: SaslQop,
        ) -> Result<Self> {
            let (mut socket, _) = listener.accept().await?;
            socket.set_nodelay(true)?;
            let mut preamble = [0; 7];
            socket.read_exact(&mut preamble).await?;
            assert_eq!(&preamble, b"hrpc\x09\x00\xdf");
            assert!(receive(&mut socket, SaslState::Negotiate)
                .await?
                .token
                .is_none());
            let (method, mechanism, name, host) = match qop {
                SaslQop::AuthInt => ("TOKEN", "DIGEST-MD5", "", "default"),
                SaslQop::AuthConf => ("KERBEROS", "GSSAPI", service, "localhost"),
                SaslQop::Auth => unreachable!(),
            };
            let auth = SaslAuth {
                method: method.into(),
                mechanism: mechanism.into(),
                protocol: Some(name.into()),
                server_id: Some(host.into()),
                challenge: None,
            };
            let offer = RpcSaslProto {
                state: SaslState::Negotiate,
                auths: vec![
                    SaslAuth {
                        method: "SIMPLE".into(),
                        ..Default::default()
                    },
                    auth.clone(),
                ],
                ..Default::default()
            };
            socket.write_all(&response(SASL_CALL_ID, &offer)).await?;
            let init = receive(&mut socket, SaslState::Initiate).await?;
            assert_eq!(init.auths, [auth]);
            let initial = init.token.unwrap();
            let (signer, seals) = if qop == SaslQop::AuthInt {
                assert!(initial.is_empty());
                (digest(&mut socket, service).await?, None)
            } else {
                assert_eq!(initial, format!("init-{service}").as_bytes());
                let (signer, seals) = gssapi(&mut socket, service).await?;
                (signer, Some(seals))
            };
            send(&mut socket, SaslState::Success, None).await?;
            let mut peer = Self {
                socket,
                protocol,
                client_id: vec![],
                signer,
                seals,
            };
            let frame = peer.read_wrapped().await?;
            let mut buf = &frame[4..];
            let header: RpcRequestHeaderProto = take(&mut buf);
            assert_eq!(header.call_id, CONNECTION_CONTEXT_CALL_ID);
            assert_eq!(header.client_id.len(), 16);
            peer.client_id = header.client_id;
            let context: IpcConnectionContextProto = take(&mut buf);
            assert!(buf.is_empty());
            assert_eq!(context.protocol.as_deref(), Some(protocol));
            let user = context.user_info.unwrap();
            assert_eq!(user.real_user, None);
            assert_eq!(
                user.effective_user.as_deref(),
                (qop == SaslQop::AuthConf).then_some("alice")
            );
            Ok(peer)
        }

        async fn read_wrapped(&mut self) -> Result<Vec<u8>> {
            let token = receive(&mut self.socket, SaslState::Wrap)
                .await?
                .token
                .unwrap();
            assert!(token.len() > 16);
            let mut signed = token.clone();
            if let Some([rx, _]) = &mut self.seals {
                rx.apply(&mut signed);
            }
            let frame = self.signer.unwrap(&signed)?;
            assert_eq!(token.len(), frame.len() + 16);
            assert_eq!(token.starts_with(&frame), self.seals.is_none());
            // All test requests fit in the advertised 64 KiB record.
            assert_eq!(
                u32::from_be_bytes(frame[..4].try_into().unwrap()) as usize,
                frame.len() - 4
            );
            Ok(frame)
        }

        async fn call<M: ProtoMessage>(&mut self, id: i32, method: &str) -> Result<M> {
            let frame = self.read_wrapped().await?;
            let mut buf = &frame[4..];
            let header: RpcRequestHeaderProto = take(&mut buf);
            assert_eq!(header.call_id, id);
            assert_eq!(header.client_id, self.client_id);
            assert_eq!(header.retry_count(), 0);
            let rpc: RequestHeaderProto = take(&mut buf);
            assert_eq!(rpc.declaring_class_protocol_name, self.protocol);
            assert_eq!(rpc.client_protocol_version, 1);
            assert_eq!(rpc.method_name, method);
            let body = take(&mut buf);
            assert!(buf.is_empty());
            Ok(body)
        }

        fn wrap(&mut self, bytes: &[u8]) -> Result<Vec<u8>> {
            let mut token = self.signer.wrap(bytes)?;
            if let Some([_, tx]) = &mut self.seals {
                tx.apply(&mut token);
            }
            assert_eq!(token.starts_with(bytes), self.seals.is_none());
            Ok(token)
        }

        async fn reply(&mut self, id: i32, body: &impl ProtoMessage) -> Result<()> {
            let frame = response(id, body);
            // Split the inner length from the protobuf payload across records.
            for part in [&frame[..4], &frame[4..]] {
                let token = self.wrap(part)?;
                send(&mut self.socket, SaslState::Wrap, Some(token)).await?;
            }
            Ok(())
        }
    }

    async fn serve(rm: TcpListener, nm: TcpListener, qop: SaslQop) -> Result<()> {
        let port = nm.local_addr()?.port();
        let id: ContainerIdProto = WORKER.try_into()?;
        let mut am = Peer::accept(rm, "AMRM", AM, qop).await?;
        let reg: RegisterApplicationMasterRequestProto =
            am.call(0, "registerApplicationMaster").await?;
        assert_eq!(reg.host.as_deref(), Some("secure-am"));
        assert_eq!(reg.rpc_port, Some(6123));
        am.reply(
            0,
            &apache::RegisterApplicationMasterResponseProto::default(),
        )
        .await?;
        let ask: apache::AllocateRequestProto = am.call(1, "allocate").await?;
        assert_eq!(ask.response_id, Some(0));
        assert_eq!(ask.ask.len(), 1);
        let request = &ask.ask[0];
        assert_eq!(request.num_containers, Some(1));
        assert_eq!(
            request.capability,
            Some(ResourceProto {
                memory: Some(2048),
                virtual_cores: Some(2)
            })
        );
        am.reply(
            1,
            &apache::AllocateResponseProto {
                response_id: Some(1),
                allocated_containers: vec![ContainerProto {
                    id: Some(id.clone()),
                    node_id: Some(NodeIdProto {
                        host: Some("127.0.0.1".into()),
                        port: Some(port.into()),
                    }),
                    priority: request.priority.clone(),
                    resource: request.capability.clone(),
                    container_token: Some(token("Container")),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await?;

        let mut worker = Peer::accept(nm, "NM", NM, qop).await?;
        let start: StartContainersRequestProto = worker.call(0, "startContainers").await?;
        assert_eq!(start.start_container_request.len(), 1);
        let launch = &start.start_container_request[0];
        assert_eq!(launch.container_token, Some(token("Container")));
        assert_eq!(
            launch.container_launch_context.as_ref().unwrap().command,
            ["./bin/secure-tm"]
        );
        worker
            .reply(
                0,
                &StartContainersResponseProto {
                    succeeded_requests: vec![id.clone()],
                    ..Default::default()
                },
            )
            .await?;
        let stop: StopContainersRequestProto = worker.call(1, "stopContainers").await?;
        assert_eq!(stop.container_id, [id.clone()]);
        worker
            .reply(
                1,
                &StopContainersResponseProto {
                    succeeded_requests: vec![id],
                    ..Default::default()
                },
            )
            .await?;

        // Corrupt a protected response after the successful AMRM/NM round trip.
        let beat: apache::AllocateRequestProto = am.call(2, "allocate").await?;
        assert_eq!(beat.response_id, Some(1));
        assert!(beat.ask.is_empty() && beat.release.is_empty());
        let frame = response(
            2,
            &apache::AllocateResponseProto {
                response_id: Some(2),
                ..Default::default()
            },
        );
        let mut bad = am.wrap(&frame)?;
        bad[frame.len() - 1] ^= 1;
        send(&mut am.socket, SaslState::Wrap, Some(bad)).await?;
        assert_eq!(am.socket.read(&mut [0]).await?, 0);
        assert_eq!(worker.socket.read(&mut [0]).await?, 0);
        Ok(())
    }

    async fn run(qop: SaslQop) -> Result<()> {
        let (rm, scheduler_address) = listen().await;
        let (nm, node) = listen().await;
        let client = async {
            let mut credentials = HadoopCredentials::new();
            for service in ["AMRM", "NM"] {
                credentials.add_token(service, token(service));
            }
            let credentials =
                HadoopCredentials::read_token_storage(&credentials.write_token_storage_v1()?)?;
            let am = NativeYarnAmrmClient::connect_with_auth(
                YarnIpcConfig {
                    scheduler_address,
                    am_host: "secure-am".into(),
                    am_rpc_port: 6123,
                    rpc: identity(),
                },
                auth("AMRM", qop, &credentials)?,
                auth("NM", qop, &credentials)?,
            )
            .await?;
            am.register_application_master(APP, "https://secure-am:8081")
                .await?;
            let resource = ResourceSpec::new(2048, 2);
            am.request_container(
                APP,
                ContainerRequest {
                    request_id: 71,
                    resource,
                    node_label: None,
                },
            )
            .await?;
            let grants = am.allocate(APP).await?.allocated_containers;
            assert_eq!(grants.len(), 1);
            let grant = &grants[0];
            assert_eq!(
                (grant.id, grant.request_id, grant.resource),
                (WORKER, 71, resource)
            );
            assert_eq!(grant.node_id, node);
            let nodes = am.node_manager_client();
            nodes
                .start_container(
                    grant,
                    ContainerLaunchContextBuilder::new("./bin/secure-tm").build()?,
                )
                .await?;
            nodes.stop_container(grant.id, &grant.node_id).await?;
            let err = am.allocate(APP).await.unwrap_err();
            assert_eq!(err.code(), ErrorCode::Rpc);
            assert!(err.message.contains("invalid SASL record MAC"), "{err}");
            am.shutdown().await;
            Ok(())
        };
        tokio::try_join!(serve(rm, nm, qop), client)?;
        Ok(())
    }

    #[tokio::test]
    async fn yarn_native_hrpc_v9_sasl_kerberos_qop_e2e() -> Result<()> {
        for qop in [SaslQop::AuthInt, SaslQop::AuthConf] {
            timeout(Duration::from_secs(15), run(qop))
                .await
                .expect("SASL deadline")?;
        }
        Ok(())
    }
}

// Compile the Python bindings against the same workspace libraries as the pool
// test, with a separate entry point so either test can run on its own.
#[cfg(test)]
#[test]
fn pyflink_arrow_ipc_vectorized_udf_and_datastream_table_bindings_e2e() -> std::io::Result<()> {
    use std::{
        fs,
        path::{Path, PathBuf},
        process::Command,
    };

    const TOOLCHAIN: &str = "+1.85.1-x86_64-unknown-linux-gnu";
    const TARGET: &str = "/tmp/flink-m11s3p2-it-target";
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let build = Command::new("/home/box/.cargo/bin/cargo")
        .current_dir(root)
        .args([
            TOOLCHAIN,
            "build",
            "--locked",
            "--offline",
            "--lib",
            "-p",
            "flink-python",
            "-p",
            "flink-table-common",
            "-p",
            "tokio",
            "--target-dir",
            TARGET,
        ])
        .status()?;
    assert!(build.success(), "flink-python build failed");

    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let dir = Path::new(TARGET).join(format!("bindings-{}", flink_core::JobID::new()));
    fs::create_dir(&dir)?;
    let scratch = Scratch(dir);
    let source = scratch.0.join("main.rs");
    let binary = scratch.0.join("bindings");
    let workers = scratch.0.join("workers");
    fs::create_dir(&workers)?;
    let suite = root.join("tests/m11_metrics_python_and_yarn_native_e2e.rs");
    fs::write(
        &source,
        format!(
            r#"
#[allow(dead_code, reason = "the suite's own main runs the pool test")]
#[path = {suite:?}]
mod suite;
fn main() -> Result<(), Box<dyn std::error::Error>> {{
    suite::pyflink::run()
}}
"#
        ),
    )?;
    let mut rustc = Command::new("/home/box/.cargo/bin/rustc");
    rustc.args([
        TOOLCHAIN,
        "--edition=2021",
        "-Dwarnings",
        "-L",
        &format!("dependency={TARGET}/debug/deps"),
    ]);
    for name in ["flink_python", "flink_table_common", "tokio"] {
        rustc.args(["--extern", &format!("{name}={TARGET}/debug/lib{name}.rlib")]);
    }
    assert!(rustc.arg(source).arg("-o").arg(&binary).status()?.success());
    let status = Command::new(binary).env("TMPDIR", &workers).status()?;
    assert!(status.success(), "PyFlink Arrow and API bindings failed");
    assert!(
        fs::read_dir(workers)?.next().is_none(),
        "leaked Python environment"
    );
    Ok(())
}

#[cfg(not(test))]
pub mod pyflink {
    use flink_python::{
        decode_arrow_ipc_stream, encode_arrow_ipc_batches, ArrowArray, ArrowDataType as A,
        ArrowField, ArrowRecordBatch as Batch, ArrowSchema, DataStreamBindingPlan,
        PythonConfigOptions, PythonEnvManager, PythonFunctionKind as Kind, PythonFunctionRunner,
        PythonProcessTransport, PythonStreamExecutionEnvironment, PythonTableColumn as Column,
        PythonTableEnvironment, PythonTableFunctionKind as TableKind, PythonTableSchema as Schema,
        PythonUdfDescriptor as Descriptor, PythonWorkerPool, PythonWorkerPoolConfig,
        TableBindingPlan, VectorizedPythonUdf,
    };
    use flink_table_common::{FieldValue as F, LogicalType as T, RowData};
    use std::{fs, path::Path};

    type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

    const JOB: &str = r#"
def prices(cols):
    assert list(cols) == ['units', 'rate', 'enabled']
    assert all(isinstance(column, list) for column in cols.values())
    size = len(cols['units'])
    return [None if None in row else row[0] * row[1] + size if row[2] else 0
            for row in zip(*cols.values())]

def positive(n):
    return n is not None and n > 0

def increment(n):
    return n + 1

def neighbors(n):
    yield n
    yield n + 1

def parity(n):
    return n % 2

class Keyed:
    def process_element(self, value, ctx):
        key = ctx.get_current_key()
        assert key == value % 2
        yield 100 * key + value

def parts(n):
    yield n % 3, n
    yield n % 3, 1

class Sum:
    def create_accumulator(self):
        return 0
    def accumulate(self, acc, n):
        return acc + n
    def get_value(self, acc):
        return acc

def score(cols):
    assert list(cols) == ['total', 'parts_0']
    return [total + 1000 * key + len(cols['total'])
            for total, key in zip(*cols.values())]
"#;

    fn function(name: &str, kind: Kind, output: T) -> Descriptor {
        Descriptor::new(name, "m11_job", name, kind, vec![T::BigInt], output)
    }

    fn vector(name: &str, inputs: Vec<T>, limit: usize) -> Result<VectorizedPythonUdf> {
        let mut udf = Descriptor::new(
            name,
            "m11_job",
            name,
            Kind::ScalarFunction,
            inputs,
            T::BigInt,
        );
        udf.takes_row_as_input = true;
        Ok(VectorizedPythonUdf::new(udf, limit)?)
    }

    fn row(n: i64) -> RowData {
        RowData::insert(vec![F::BigInt(n)])
    }

    fn reaped(pid: u32) {
        assert!(
            pid > 1 && !Path::new(&format!("/proc/{pid}")).exists(),
            "worker {pid} survived"
        );
    }

    async fn arrow(options: &PythonConfigOptions) -> Result<Vec<RowData>> {
        let schema = ArrowSchema::new(vec![
            ArrowField::new("units", A::Int64, true),
            ArrowField::new("rate", A::Int64, true),
            ArrowField::new("enabled", A::Boolean, true),
        ]);
        let input = |units, rate, enabled| RowData::insert(vec![units, rate, enabled]);
        use F::{BigInt as N, Boolean as B, Null};
        let batches = [
            Batch::from_rows(
                schema.clone(),
                &[
                    input(N(2), N(5), B(true)),
                    input(Null, N(9), B(true)),
                    input(N(3), Null, B(true)),
                    input(N(7), N(1), B(false)),
                    input(N(3), N(5), Null),
                    input(N(-4), N(3), B(true)),
                    input(N(0), N(8), B(true)),
                    input(N(1), N(2), B(true)),
                    input(Null, N(1), B(false)),
                    input(N(3), N(7), B(true)),
                ],
            )?,
            Batch::from_rows(
                schema,
                &[
                    input(N(4), N(2), B(true)),
                    input(N(5), Null, B(true)),
                    input(N(3), N(-1), B(true)),
                ],
            )?,
        ];
        assert_eq!(batches[0].columns()[0].validity(), [0xfd, 0x02]);
        assert_eq!(batches[0].columns()[1].validity(), [0xfb, 0x03]);
        assert_eq!(batches[0].columns()[2].validity(), [0xef, 0x03]);
        let stream = encode_arrow_ipc_batches(&batches)?;
        assert_eq!(decode_arrow_ipc_stream(&stream)?, batches);

        let udf = vector("prices", vec![T::BigInt, T::BigInt, T::Boolean], 10)?
            .with_input_names(["units", "rate", "enabled"].map(String::from).into())?;
        let transport = PythonProcessTransport::spawn(options).await?;
        let pid = transport.id();
        let dir = transport.environment().working_dir.clone();
        let mut runner =
            PythonFunctionRunner::new(options.clone(), udf.into_descriptor(), transport);
        runner.open().await?;
        runner.process_element(stream).await?;
        let frames = runner.close().await?;
        reaped(pid);
        assert!(!dir.exists());
        assert_eq!(frames.len(), 1);
        let output = decode_arrow_ipc_stream(&frames[0])?;
        let expected = |values| {
            Batch::new(
                ArrowSchema::new(vec![ArrowField::new("result", A::Int64, true)]),
                vec![ArrowArray::int64(values)],
            )
        };
        assert_eq!(
            output,
            [
                expected(vec![
                    Some(20),
                    None,
                    None,
                    Some(0),
                    None,
                    Some(-2),
                    Some(10),
                    Some(12),
                    None,
                    Some(31)
                ])?,
                expected(vec![Some(11), None, Some(0)])?,
            ]
        );
        assert_eq!(output[0].columns()[0].validity(), [0xe9, 0x02]);
        assert_eq!(output[1].columns()[0].validity(), [0x05]);
        Ok(output.iter().flat_map(Batch::to_rows).collect())
    }

    async fn bindings(pool: &PythonWorkerPool, rows: Vec<RowData>) -> Result<()> {
        let inc = function("increment", Kind::ScalarFunction, T::BigInt);
        let stream = PythonStreamExecutionEnvironment::new()
            .from_collection(rows)
            .filter(function("positive", Kind::ScalarFunction, T::Boolean))?
            .map(inc.clone())?
            .flat_map(function("neighbors", Kind::TableFunction, T::BigInt))?
            .key_by(function("parity", Kind::ScalarFunction, T::BigInt))?
            .process(function("Keyed", Kind::ProcessFunction, T::BigInt))?;
        let plan = DataStreamBindingPlan::from_json(&stream.plan().to_json()?)?;
        assert_eq!(&plan, stream.plan());
        let processed = plan.execute(pool).await?;
        assert_eq!(
            processed,
            [121, 22, 111, 12, 113, 14, 32, 133, 12, 113].map(row)
        );

        let mut table = PythonTableEnvironment::create();
        table.register_function("inc", inc)?;
        table.register_function(
            "parts",
            function("parts", Kind::TableFunction, T::BigInt)
                .with_table_output(vec![T::BigInt; 2], false)?,
        )?;
        table.register_function("total", function("Sum", Kind::AggregateFunction, T::BigInt))?;
        table.register_function("score", vector("score", vec![T::BigInt; 2], 2)?)?;
        for (name, kind) in [
            ("inc", TableKind::Scalar),
            ("parts", TableKind::Table),
            ("total", TableKind::Aggregate),
            ("score", TableKind::VectorizedScalar),
        ] {
            assert_eq!(table.function_kind(name)?, kind);
        }
        let grouped = table
            .from_elements(
                processed,
                Schema::new(vec![Column::new("value", T::BigInt)]),
            )?
            .select("inc", &["value"])?
            .flat_map("parts", &["inc"])?
            .group_by(&["parts_0"])
            .aggregate("total", &["parts_1"])?;
        let sum = |k, n| RowData::insert(vec![F::BigInt(k), F::BigInt(n)]);
        assert_eq!(
            grouped.execute(pool).await?,
            [sum(2, 282), sum(1, 141), sum(0, 280)]
        );
        let scored = grouped.select_vectorized("score", &["total", "parts_0"])?;
        let plan = TableBindingPlan::from_json(&scored.plan().to_json()?)?;
        assert_eq!(&plan, scored.plan());
        drop(table);
        // The first two groups share one vectorized call. The tail has size one.
        assert_eq!(plan.execute(pool).await?, [2284, 1143, 281].map(row));
        Ok(())
    }

    #[tokio::main(flavor = "current_thread")]
    pub async fn run() -> Result<()> {
        let mut fixture = PythonEnvManager::open(&PythonConfigOptions::default())?;
        let source = fixture.spec().working_dir.join("m11_job.py");
        fs::write(&source, JOB)?;
        let options = PythonConfigOptions {
            executable: "python3".into(),
            files: vec![source.display().to_string()],
            ..Default::default()
        };
        let rows = arrow(&options).await?;
        let pool = PythonWorkerPool::new(
            options,
            PythonWorkerPoolConfig {
                max_workers: 1,
                max_restarts_per_worker: 0,
                ..Default::default()
            },
        )
        .await?;
        let pid = pool.acquire().await?.pid();
        let result = bindings(&pool, rows).await;
        pool.shutdown().await?;
        reaped(pid);
        assert_eq!(pool.metrics().total_spawned, 1);
        fixture.close()?;
        assert!(!source.exists());
        result
    }
}

//! End-to-end tests using public APIs and kernel-assigned loopback ports.

use flink_metrics::*;
use rh_common_error::{ErrorCode, Result};
use serde_json::{json, Value};
use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, UdpSocket},
    time::timeout,
};

const ADDR: &str = "127.0.0.1:0";
const LIMIT: Duration = Duration::from_secs(5);

async fn request(addr: SocketAddr, method: &str, target: &str) -> (String, String) {
    timeout(LIMIT, async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let request =
            format!("{method} {target} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await.unwrap();
        let (headers, body) = reply.split_once("\r\n\r\n").unwrap();
        assert!(headers
            .lines()
            .any(|s| s == format!("Content-Length: {}", body.len())));
        (headers.to_owned(), body.to_owned())
    })
    .await
    .expect("HTTP response timed out")
}

#[tokio::test]
async fn prometheus_concurrent_live_scrapes_routes_and_shutdown() -> Result<()> {
    let metrics = Arc::new(MetricsRegistry::new());
    let count = Arc::new(AtomicI64::new(2));
    metrics.register_with_labels(
        &["task"],
        "records",
        Labels::from([("job-id".into(), "西\"\\\n".into())]),
        Metric::Counter(count.clone()),
    )?;
    let exporter = PrometheusHttpExporter::bind(
        PrometheusExporterConfig {
            port: 0,
            metric_prefix: "flink_".into(),
            ..Default::default()
        },
        metrics.clone(),
    )
    .await?;
    let addr = exporter.local_addr();
    assert!(addr.ip().is_loopback());
    assert_ne!(addr.port(), 0);

    // A partial header must not block other connections.
    let mut slow = TcpStream::connect(addr).await?;
    slow.write_all(b"GET /metrics HTTP/1.1\r\nHost: local")
        .await?;
    let (first, second, health) = tokio::join!(
        request(addr, "GET", "/metrics"),
        request(addr, "GET", "/metrics?format=text"),
        request(addr, "GET", "/healthz")
    );
    assert_eq!(first, second);
    assert!(first.0.starts_with("HTTP/1.1 200 OK\r\n"));
    assert!(first
        .0
        .contains("Content-Type: text/plain; version=0.0.4; charset=utf-8"));
    assert_eq!(
        first.1,
        concat!(
            "# HELP flink_task_records task.records\n# TYPE flink_task_records counter\n",
            "flink_task_records{job_id=\"西\\\"\\\\\\n\"} 2\n"
        )
    );
    assert!(health.0.starts_with("HTTP/1.1 200"));
    drop(slow);

    count.inc(9);
    let delay = Arc::new(FlinkHistogram::default());
    delay.update(7);
    delay.update(9);
    metrics.register_histogram(&["task"], "latency", delay)?;
    let body = request(addr, "GET", "/metrics").await.1;
    assert!(body.contains("} 11\n"));
    assert!(body.contains("flink_task_latency_sum 16\n"));
    metrics.unregister(&["task"], "latency");
    assert!(!request(addr, "GET", "/metrics").await.1.contains("latency"));
    assert!(request(addr, "GET", "/")
        .await
        .0
        .starts_with("HTTP/1.1 200"));
    assert!(request(addr, "GET", "/unknown")
        .await
        .0
        .starts_with("HTTP/1.1 404"));
    let post = request(addr, "POST", "/metrics").await.0;
    assert!(post.starts_with("HTTP/1.1 405"));
    assert!(post.contains("Allow: GET"));
    timeout(LIMIT, exporter.shutdown()).await.unwrap()?;
    assert!(TcpStream::connect(addr).await.is_err());
    Ok(())
}

#[tokio::test]
async fn blocking_gauge_does_not_block_health_checks() -> Result<()> {
    let metrics = Arc::new(MetricsRegistry::new());
    let (entered, started) = tokio::sync::oneshot::channel();
    let entered = std::sync::Mutex::new(Some(entered));
    let (release, wait) = std::sync::mpsc::channel();
    let wait = std::sync::Mutex::new(wait);
    metrics.register(
        &[],
        "slow",
        Metric::Gauge(Arc::new(move || {
            entered.lock().unwrap().take().unwrap().send(()).unwrap();
            wait.lock().unwrap().recv_timeout(LIMIT).unwrap();
            9.0
        })),
    )?;
    let exporter = PrometheusHttpExporter::bind(
        PrometheusExporterConfig {
            port: 0,
            ..Default::default()
        },
        metrics,
    )
    .await?;
    let addr = exporter.local_addr();
    let scrape = tokio::spawn(request(addr, "GET", "/metrics"));
    timeout(LIMIT, started).await.unwrap().unwrap();
    assert_eq!(request(addr, "GET", "/healthz").await.1, "OK\n");
    release.send(()).unwrap();
    assert!(scrape.await.unwrap().1.ends_with("slow 9\n"));
    exporter.shutdown().await
}

#[tokio::test]
async fn dropping_exporter_releases_its_listener() -> Result<()> {
    let exporter = PrometheusHttpExporter::bind(
        PrometheusExporterConfig {
            port: 0,
            ..Default::default()
        },
        Arc::new(MetricsRegistry::new()),
    )
    .await?;
    let addr = exporter.local_addr();
    drop(exporter);
    timeout(LIMIT, async {
        while TcpListener::bind(addr).await.is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("dropped exporter still owns its socket");
    Ok(())
}

async fn collect_post(listener: &TcpListener, status: &str) -> (String, Value) {
    timeout(LIMIT, async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(socket);
        let mut headers = String::new();
        while !headers.ends_with("\r\n\r\n") {
            assert_ne!(reader.read_line(&mut headers).await.unwrap(), 0);
        }
        let len = headers
            .lines()
            .find_map(|line| line.strip_prefix("Content-Length: "))
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let mut body = vec![0; len];
        reader.read_exact(&mut body).await.unwrap();
        let json = serde_json::from_slice(&body).unwrap();
        let response =
            format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        reader
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
        (headers, json)
    })
    .await
    .expect("collector did not receive a complete POST")
}

#[tokio::test]
async fn otlp_posts_json_and_only_commits_deltas_after_2xx() -> Result<()> {
    let listener = TcpListener::bind(ADDR).await?;
    let addr = listener.local_addr()?;
    let reporter = OpenTelemetryReporter::new(OpenTelemetryReporterConfig {
        endpoint: format!("http://{addr}/v1/metrics"),
        service_name: "payments".into(),
        headers: Labels::from([
            ("X-Tenant".into(), "demo".into()),
            ("Authorization".into(), "Bearer abc".into()),
        ]),
        timeout: LIMIT,
        ..Default::default()
    })?;
    let registry = MetricsRegistry::new();
    let count = Arc::new(AtomicI64::new(0));
    registry.register_with_labels(
        &["job"],
        "writes",
        Labels::from([("region".into(), "上海".into())]),
        Metric::Counter(count.clone()),
    )?;
    for (status, increment, expected) in [
        ("202 Accepted", 7, 7),
        ("503 Unavailable", 2, 2),
        ("200 OK", 3, 5),
        ("2000 Invalid", 1, 1),
        ("204 No Content", 1, 2),
    ] {
        count.inc(increment);
        let snapshot = registry.snapshot();
        let (result, (head, body)) =
            tokio::join!(reporter.flush(&snapshot), collect_post(&listener, status));
        if status.starts_with("503") {
            let error = result.unwrap_err();
            assert_eq!(error.code(), ErrorCode::Network);
            assert!(error.message.contains("503"));
        } else if status.starts_with("2000") {
            assert!(result.is_err());
        } else {
            result?;
        }
        assert!(head.starts_with(&format!("POST /v1/metrics HTTP/1.1\r\nHost: {addr}\r\n")));
        for header in [
            "Content-Type: application/json",
            "X-Tenant: demo",
            "Authorization: Bearer abc",
        ] {
            assert!(head.lines().any(|line| line == header), "{head}");
        }
        let resource = &body["resourceMetrics"][0];
        assert_eq!(
            resource["resource"]["attributes"][0]["value"]["stringValue"],
            "payments"
        );
        let metric = &resource["scopeMetrics"][0]["metrics"][0];
        assert_eq!(metric["name"], "job.writes");
        let point = &metric["sum"]["dataPoints"][0];
        assert_eq!(point["asInt"], expected.to_string());
        assert_eq!(point["attributes"][1]["value"]["stringValue"], "上海");
    }
    drop(listener);
    assert!(reporter.flush(&registry.snapshot()).await.is_err());
    Ok(())
}

#[tokio::test]
async fn otlp_times_out_if_the_collector_never_responds() -> Result<()> {
    let listener = TcpListener::bind(ADDR).await?;
    let reporter = OpenTelemetryReporter::new(OpenTelemetryReporterConfig {
        endpoint: format!("http://{}", listener.local_addr()?),
        timeout: Duration::from_millis(50),
        ..Default::default()
    })?;
    // The OS can complete the handshake but nobody reads or responds.
    let err = timeout(LIMIT, reporter.flush(&MetricsSnapshot::default()))
        .await
        .unwrap()
        .unwrap_err();
    assert!(err.message.contains("timed out"));
    Ok(())
}

#[tokio::test]
async fn statsd_udp_packets_contain_every_line_and_respect_the_byte_limit() -> Result<()> {
    let socket = UdpSocket::bind(ADDR).await?;
    let reporter = StatsDReporter::new(StatsDReporterConfig {
        port: socket.local_addr()?.port(),
        prefix: "app".into(),
        max_packet_size: 48,
        ..Default::default()
    })?;
    let registry = MetricsRegistry::new();
    let mut expected = Vec::new();
    for n in 0..8 {
        registry.register_with_labels(
            &[],
            "rows",
            Labels::from([("job".into(), format!("x:{n}"))]),
            Metric::Counter(Arc::new(AtomicI64::new(n))),
        )?;
        expected.push(format!("app.rows:{n}|c|#job:x_{n}"));
    }
    registry.register(&[], "load", Metric::Gauge(Arc::new(|| 0.5)))?;
    expected.push("app.load:0.5|g".into());
    reporter.flush(&registry.snapshot()).await?;
    let mut actual = Vec::new();
    let mut datagrams = 0;
    while actual.len() < expected.len() {
        let mut buf = [0; 1024];
        let n = timeout(LIMIT, socket.recv(&mut buf)).await.unwrap()?;
        assert!((1..=48).contains(&n));
        actual.extend(
            std::str::from_utf8(&buf[..n])
                .unwrap()
                .split('\n')
                .map(str::to_owned),
        );
        datagrams += 1;
    }
    assert!(datagrams > 1 && datagrams < expected.len());
    expected.sort();
    actual.sort();
    assert_eq!(actual, expected);
    Ok(())
}

#[tokio::test]
async fn jmx_bridge_serves_current_tree_and_decodes_property_filters() -> Result<()> {
    let metrics = MetricsRegistry::new();
    let reporter = JmxReporter::default();
    let bridge = JmxHttpBridge::bind(ADDR, reporter.server()).await?;
    let addr = bridge.local_addr();
    let tags = Labels::from([("job_name".into(), "a b,c".into())]);
    metrics.register_with_labels(
        &["task"],
        "rows",
        tags.clone(),
        Metric::Counter(Arc::new(AtomicI64::new(30))),
    )?;
    metrics.register(&["job"], "load", Metric::Gauge(Arc::new(|| 0.5)))?;
    reporter.report(&metrics.snapshot())?;
    let (headers, body) = request(addr, "GET", "/jmx").await;
    assert!(headers.starts_with("HTTP/1.1 200"));
    assert!(headers.contains("Content-Type: application/json"));
    let tree: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(tree, reporter.server().snapshot_json());
    assert_eq!(tree["beans"].as_array().unwrap().len(), 2);
    let target = "/jmx?qry=org.apache.flink.%2A%3Ajob_name%3D%22a+b%2Cc%22%2C%2A";
    let filtered: Value = serde_json::from_str(&request(addr, "GET", target).await.1).unwrap();
    assert_eq!(
        filtered,
        json!({"beans":[{
            "object_name": "org.apache.flink.task:job_name=\"a b,c\",name=rows",
            "mbean_type":"Counter", "attributes":{"Count":30}
        }]})
    );
    metrics.unregister_with_labels(&["task"], "rows", &tags);
    reporter.report(&metrics.snapshot())?;
    assert_eq!(request(addr, "GET", target).await.1, r#"{"beans":[]}"#);
    assert!(request(addr, "GET", "/jmx?qry=%Z")
        .await
        .0
        .starts_with("HTTP/1.1 400"));
    assert!(request(addr, "GET", "/unknown")
        .await
        .0
        .starts_with("HTTP/1.1 404"));
    bridge.shutdown().await?;
    assert!(TcpStream::connect(addr).await.is_err());
    Ok(())
}

#[tokio::test]
async fn registry_fans_out_one_sample_to_all_transports() -> Result<()> {
    let http = TcpListener::bind(ADDR).await?;
    let udp = UdpSocket::bind(ADDR).await?;
    let (exporter, prometheus) = PrometheusHttpExporter::bind_cached(PrometheusExporterConfig {
        port: 0,
        ..Default::default()
    })
    .await?;
    let otel = OpenTelemetryReporter::new(OpenTelemetryReporterConfig {
        endpoint: format!("http://{}/custom?x=1", http.local_addr()?),
        timeout: LIMIT,
        ..Default::default()
    })?;
    let statsd = StatsDReporter::new(StatsDReporterConfig {
        port: udp.local_addr()?.port(),
        ..Default::default()
    })?;
    let jmx = JmxReporter::default();
    let server = jmx.server();
    let mut reporters = ReporterRegistry::new();
    let config = ReporterConfig {
        prefix: "flink.".into(),
        ..Default::default()
    };
    reporters.register(Box::new(prometheus), &config)?;
    reporters.register(Box::new(otel), &config)?;
    reporters.register(Box::new(statsd), &config)?;
    reporters.register(Box::new(jmx), &config)?;
    let reads = Arc::new(AtomicI64::new(0));
    let calls = reads.clone();
    let metrics = MetricsRegistry::new();
    metrics.register(
        &[],
        "load",
        Metric::Gauge(Arc::new(move || {
            (calls.fetch_add(1, Ordering::SeqCst) + 1) as f64
        })),
    )?;

    let worker = tokio::task::spawn_blocking(move || {
        let results = reporters.report_all(&metrics);
        (reporters, results)
    });
    let (result, (head, body)) = tokio::join!(worker, collect_post(&http, "200 OK"));
    let (mut reporters, results) = result.unwrap();
    assert_eq!(results.len(), 4);
    for result in results.into_values() {
        result?;
    }
    assert!(head.starts_with("POST /custom?x=1 HTTP/1.1"));
    let gauge = &body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0];
    assert_eq!(gauge["name"], "flink.load");
    assert_eq!(gauge["gauge"]["dataPoints"][0]["asDouble"], 1.0);
    let mut buf = [0; 128];
    let n = timeout(LIMIT, udp.recv(&mut buf)).await.unwrap()?;
    assert_eq!(&buf[..n], b"flink.load:1|g");
    assert_eq!(
        server
            .get("org.apache.flink:name=flink.load")
            .unwrap()
            .attributes["Value"],
        JmxAttributeValue::Double(1.0)
    );
    assert!(request(exporter.local_addr(), "GET", "/metrics")
        .await
        .1
        .ends_with("load 1\n"));
    assert_eq!(reads.count(), 1);
    assert!(reporters.close_all().values().all(|result| result.is_ok()));
    assert!(server.list().is_empty());
    exporter.shutdown().await
}

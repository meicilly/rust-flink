use crate::*;
use rh_common_error::{ErrorCode, Result};
use serde_json::{json, Value};
use std::sync::{atomic::AtomicI64, Arc};

struct TestMeter;

impl Meter for TestMeter {
    fn count(&self) -> i64 {
        123
    }

    fn rate(&self) -> f64 {
        4.5
    }
}

fn counter(n: i64) -> Metric {
    Metric::Counter(Arc::new(AtomicI64::new(n)))
}

fn histogram() -> Arc<FlinkHistogram> {
    let histogram = Arc::new(FlinkHistogram::default());
    for value in [7, 3, 5] {
        histogram.update(value);
    }
    histogram
}

fn all_types() -> Result<MetricsRegistry> {
    let metrics = MetricsRegistry::new();
    let tags = Labels::from([("<job_name>".into(), "ingest".into())]);
    metrics.register_with_labels(&["task"], "rows", tags, counter(17))?;
    metrics.register(&["task"], "load", Metric::Gauge(Arc::new(|| 0.25)))?;
    metrics.register_histogram(&["task"], "delay", histogram())?;
    metrics.register_meter(&["task"], "events", Arc::new(TestMeter))?;
    Ok(metrics)
}

#[test]
fn bounded_quantiles_keep_exact_streaming_totals_and_frozen_readings() -> Result<()> {
    let metrics = MetricsRegistry::new();
    let delay = Arc::new(FlinkHistogram::new(2));
    metrics.register_histogram(&["job", "worker"], "delay.ms", delay.clone())?;
    metrics.register_meter(&[], "events", Arc::new(TestMeter))?;
    assert!(metrics.register(&[], "events", counter(1)).is_err());
    assert_eq!(delay.quantile(0.5), None);
    assert_eq!(delay.quantile(f64::NAN), None);
    for n in [1, 2, 3] {
        delay.update(n);
    }
    let frozen = metrics.snapshot();
    delay.update(100);
    assert_eq!(delay.quantile(0.5), Some(3.0));
    let sample = frozen.readings().find(|r| r.name == "delay.ms").unwrap();
    assert_eq!(sample.scope, "job.worker");
    let ReadingValue::Histogram {
        count,
        statistics: Some(stats),
        quantiles,
    } = sample.value
    else {
        panic!("missing histogram statistics");
    };
    assert_eq!(count, 3);
    assert_eq!((stats.sum, stats.min, stats.max), (6, 1, 3));
    assert_eq!((stats.mean, stats.stddev), (2.0, 1.0));
    assert_eq!(quantiles[0], (0.5, 2.0));
    assert_eq!(frozen.samples()[0].value, MetricValue::Gauge(4.5));
    metrics.unregister(&[], "events");
    assert_eq!(metrics.snapshot().readings().count(), 1);
    Ok(())
}

#[test]
fn prometheus_escapes_labels_filters_and_reserves_summary_and_meter_series() -> Result<()> {
    let metrics = MetricsRegistry::new();
    let labels = Labels::from([
        ("<job-name>".into(), "a\\b\"c\nd".into()),
        ("private".into(), "omit".into()),
    ]);
    metrics.register_histogram_with_labels(&["task"], "latency", labels.clone(), histogram())?;
    metrics.register(&["task"], "latency_sum", counter(11))?;
    metrics.register_meter_with_labels(&["task"], "events", labels, Arc::new(TestMeter))?;
    let config = PrometheusExporterConfig {
        metric_prefix: "flink_".into(),
        include_labels: Some(["<job-name>".into()].into()),
        ..Default::default()
    };
    let snapshot = metrics.snapshot();
    let text = PrometheusReporter::with_config(config.clone()).render(&snapshot);
    assert!(text
        .contains("# HELP flink_task_latency task.latency\n# TYPE flink_task_latency summary\n"));
    let label = r#"job_name="a\\b\"c\nd""#;
    for expected in [
        format!("flink_task_latency{{{label},quantile=\"0.5\"}} 5\n"),
        format!("flink_task_latency_count{{{label}}} 3\n"),
        format!("flink_task_latency_sum{{{label}}} 15\n"),
        format!("flink_task_events_rate{{{label}}} 4.5\n"),
        format!("flink_task_events_count{{{label}}} 123\n"),
    ] {
        assert!(text.contains(&expected), "{expected} missing in {text}");
    }
    assert!(text.contains("# TYPE flink_task_events_rate gauge\n"));
    assert!(text.contains("# TYPE flink_task_events_count counter\n"));
    assert!(text.contains("flink_task_latency_sum_2 11\n"));
    assert!(!text.contains("private"));
    let sanitized = PrometheusReporter::with_config(PrometheusExporterConfig {
        filter_label_value_characters: true,
        ..config
    })
    .render(&snapshot);
    assert!(sanitized.contains("job_name=\"a_b_c_d\""));
    Ok(())
}

fn find_metric<'a>(metrics: &'a Value, name: &str) -> &'a Value {
    metrics
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == name)
        .unwrap()
}

#[tokio::test]
async fn otlp_groups_points_by_name_and_maps_flink_types_to_protobuf_json() -> Result<()> {
    let registry = all_types()?;
    registry.register_with_labels(
        &["task"],
        "rows",
        Labels::from([("<job_name>".into(), "sink".into())]),
        counter(i64::MAX),
    )?;
    registry.register(&[], "nonfinite", Metric::Gauge(Arc::new(|| f64::INFINITY)))?;
    let reporter = OpenTelemetryReporter::new(OpenTelemetryReporterConfig {
        service_name: "demo".into(),
        resource_attributes: Labels::from([("service.version".into(), "2.0".into())]),
        metric_prefix: "flink.".into(),
        ..Default::default()
    })?;
    let payload = reporter.payload(&registry.snapshot()).await;
    let resource = &payload["resourceMetrics"][0];
    assert_eq!(
        resource["resource"]["attributes"],
        json!([
            {"key":"service.name","value":{"stringValue":"demo"}},
            {"key":"service.version","value":{"stringValue":"2.0"}}
        ])
    );
    let scope = &resource["scopeMetrics"][0];
    assert!(scope["scope"]["name"].is_string());
    let metrics = &scope["metrics"];
    assert_eq!(metrics.as_array().unwrap().len(), 6);
    let sum = &find_metric(metrics, "flink.task.rows")["sum"];
    assert_eq!(sum["aggregationTemporality"], 1);
    assert_eq!(sum["isMonotonic"], true);
    let points = sum["dataPoints"].as_array().unwrap();
    assert_eq!(points.len(), 2);
    assert_eq!(points[0]["asInt"], "17");
    assert_eq!(points[1]["asInt"], i64::MAX.to_string());
    assert_eq!(
        points[0]["attributes"],
        json!([
            {"key":"flink.scope","value":{"stringValue":"task"}},
            {"key":"job_name","value":{"stringValue":"ingest"}}
        ])
    );
    let nanos = |key: &str| points[0][key].as_str().unwrap().parse::<u64>().unwrap();
    assert!(nanos("timeUnixNano") >= nanos("startTimeUnixNano"));
    assert!(nanos("timeUnixNano") > 1_000_000_000_000_000_000);
    let gauge = |name| &find_metric(metrics, name)["gauge"]["dataPoints"][0]["asDouble"];
    assert_eq!(gauge("flink.task.load"), 0.25);
    assert_eq!(gauge("flink.task.events.rate"), 4.5);
    assert_eq!(gauge("flink.nonfinite"), "Infinity");
    assert_eq!(
        find_metric(metrics, "flink.task.events.count")["sum"]["dataPoints"][0]["asInt"],
        "123"
    );
    let delay = &find_metric(metrics, "flink.task.delay")["summary"]["dataPoints"][0];
    assert_eq!(delay["sum"], 15.0);
    assert_eq!(delay["count"], "3");
    assert_eq!(
        delay["quantileValues"][1],
        json!({"quantile":0.5,"value":5.0})
    );
    assert_eq!(
        delay["quantileValues"][7],
        json!({"quantile":1.0,"value":7})
    );
    Ok(())
}

#[test]
fn otlp_rejects_invalid_urls_and_unsafe_request_headers() {
    for endpoint in [
        "https://localhost",
        "http://",
        "http://host:0/",
        "http://host:70000",
        "http://user@host",
        "http://[::1",
        "http://host/#fragment",
        "http://host/\r\nX: bad",
    ] {
        assert!(
            OpenTelemetryReporter::new(OpenTelemetryReporterConfig {
                endpoint: endpoint.into(),
                ..Default::default()
            })
            .is_err(),
            "{endpoint}"
        );
    }
    for (name, value) in [
        ("Content-Length", "1"),
        ("TRANSFER-encoding", "chunked"),
        ("Bad Header", "x"),
        ("Auth", "a\nBad: 1"),
    ] {
        assert!(OpenTelemetryReporter::new(OpenTelemetryReporterConfig {
            headers: Labels::from([(name.into(), value.into())]),
            ..Default::default()
        })
        .is_err());
    }
}

#[test]
fn statsd_formats_meters_histogram_statistics_and_sanitized_tags() -> Result<()> {
    let metrics = all_types()?;
    metrics.register_with_labels(
        &["a b"],
        "x:y|z@t",
        Labels::from([("foo:bar".into(), "x |@,\ny".into())]),
        Metric::Gauge(Arc::new(|| -2.0)),
    )?;
    let reporter = StatsDReporter::new(StatsDReporterConfig {
        prefix: "app.".into(),
        ..Default::default()
    })?;
    let lines = reporter.format_lines(&metrics.snapshot());
    assert_eq!(
        lines,
        [
            "app.a_b.x_y_z_t:0|g|#foo_bar:x_____y",
            "app.a_b.x_y_z_t:-2|g|#foo_bar:x_____y",
            "app.task.delay.count:3|g",
            "app.task.delay.min:3|g",
            "app.task.delay.max:7|g",
            "app.task.delay.mean:5|g",
            "app.task.delay.stddev:2|g",
            "app.task.delay.p50:5|g",
            "app.task.delay.p75:7|g",
            "app.task.delay.p95:7|g",
            "app.task.delay.p98:7|g",
            "app.task.delay.p99:7|g",
            "app.task.delay.p999:7|g",
            "app.task.events.rate:4.5|g",
            "app.task.events.count:123|c",
            "app.task.load:0.25|g",
            "app.task.rows:17|c|#job_name:ingest"
        ]
    );
    Ok(())
}

#[test]
fn statsd_counts_utf8_bytes_and_separators_and_rejects_oversize_lines() -> Result<()> {
    let registry = MetricsRegistry::new();
    for name in ["a", "b", "é"] {
        registry.register(&[], name, counter(1))?;
    }
    let snapshot = registry.snapshot();
    let config = StatsDReporterConfig {
        max_packet_size: 11,
        sanitize: false,
        ..Default::default()
    };
    let reporter = StatsDReporter::new(config.clone())?;
    assert_eq!(reporter.packets(&snapshot)?, ["a:1|c\nb:1|c", "é:1|c"]);
    assert!(reporter.packets(&MetricsSnapshot::default())?.is_empty());
    let too_small = StatsDReporter::new(StatsDReporterConfig {
        max_packet_size: 5,
        ..config
    })?;
    assert_eq!(
        too_small.packets(&snapshot).unwrap_err().code(),
        ErrorCode::Config
    );
    for (tag_format, expected) in [
        (StatsDTagFormat::None, "task.rows:17|c"),
        (StatsDTagFormat::InfluxDb, "task.rows,job_name=ingest:17|c"),
    ] {
        let reporter = StatsDReporter::new(StatsDReporterConfig {
            tag_format,
            ..Default::default()
        })?;
        assert!(reporter
            .format_lines(&all_types()?.snapshot())
            .contains(&expected.into()));
    }
    Ok(())
}

#[test]
fn object_names_quote_literals_and_query_with_unordered_property_patterns() -> Result<()> {
    let name = ObjectName::new(
        "org.apache.flink.task",
        Labels::from([
            ("name".into(), "latency".into()),
            ("host".into(), "a,b=c:d\\e\"f\n*?".into()),
        ]),
    )?;
    assert_eq!(
        name.to_string(),
        r#"org.apache.flink.task:host="a,b=c:d\\e\"f\n\*\?",name=latency"#
    );
    assert_eq!(name.to_string().parse::<ObjectName>()?, name);
    assert!(name.matches(&name.to_string())?);
    assert!(name.matches(r#"org.*.flink.t?sk:name=la*y,host="a,b=*""#)?);
    assert!(name.matches("org.apache.flink.*:name=lat*,*")?);
    assert!(!name.matches("org.apache.flink.*:name=lat*")?);
    assert!(!name.matches("org.apache.flink.*:host=wrong,*")?);
    for invalid in [
        "no-domain",
        "d:x=1,x=2",
        "d:x=\"unclosed",
        "d:x=a:b",
        "d:x=\"a\\z\"",
    ] {
        assert!(invalid.parse::<ObjectName>().is_err());
    }
    Ok(())
}

#[test]
fn jmx_typed_attributes_and_atomic_refresh_replace_the_entire_tree() -> Result<()> {
    let metrics = all_types()?;
    let reporter = JmxReporter::new(JmxReporterConfig::default())?;
    let server = reporter.server();
    reporter.report(&metrics.snapshot())?;
    assert_eq!(server.list().len(), 4);
    assert_eq!(server.query("org.apache.flink.*:*")?.len(), 4);
    assert_eq!(server.query("*:job_name=ing*,*")?.len(), 1);
    let rows = server
        .get("org.apache.flink.task:name=rows,job_name=ingest")
        .unwrap();
    assert_eq!(rows.mbean_type, JmxMBeanType::Counter);
    assert_eq!(rows.attributes["Count"], JmxAttributeValue::Long(17));
    let attributes = |name| {
        server
            .get(&format!("org.apache.flink.task:name={name}"))
            .unwrap()
            .attributes
    };
    assert_eq!(attributes("load")["Value"], JmxAttributeValue::Double(0.25));
    assert_eq!(attributes("events")["Count"], JmxAttributeValue::Long(123));
    assert_eq!(attributes("events")["Rate"], JmxAttributeValue::Double(4.5));
    let delay = attributes("delay");
    assert_eq!(delay["Count"], JmxAttributeValue::Unsigned(3));
    assert_eq!(delay["Min"], JmxAttributeValue::Long(3));
    assert_eq!(delay["Max"], JmxAttributeValue::Long(7));
    for (name, value) in [
        ("Mean", 5.0),
        ("StdDev", 2.0),
        ("50thPercentile", 5.0),
        ("95thPercentile", 7.0),
        ("99thPercentile", 7.0),
    ] {
        assert_eq!(delay[name], JmxAttributeValue::Double(value));
    }
    let old = server.snapshot_json();
    metrics.register(&["a b"], "collision", counter(1))?;
    metrics.register(&["a_b"], "collision", counter(2))?;
    assert!(reporter.report(&metrics.snapshot()).is_err());
    assert_eq!(server.snapshot_json(), old);
    let next = MetricsRegistry::new();
    next.register(&["task"], "load", Metric::Gauge(Arc::new(|| 1.0)))?;
    next.register(&["job"], "new", counter(10))?;
    reporter.report(&next.snapshot())?;
    assert_eq!(server.list().len(), 2);
    assert!(server.get(&rows.object_name.to_string()).is_none());
    assert_eq!(attributes("load")["Value"], JmxAttributeValue::Double(1.0));
    assert!(server.get("org.apache.flink.job:name=new").is_some());
    reporter.report(&MetricsSnapshot::default())?;
    assert_eq!(server.snapshot_json(), json!({"beans":[]}));
    Ok(())
}

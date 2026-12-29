use super::*;
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    io::{self, Write},
    sync::{
        atomic::{AtomicI64, Ordering},
        Arc,
    },
};

fn counter(value: i64) -> Metric {
    Metric::Counter(Arc::new(AtomicI64::new(value)))
}

fn gauge(value: f64) -> Metric {
    Metric::Gauge(Arc::new(move || value))
}

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|&(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

#[derive(Default)]
struct TestHistogram(Mutex<Vec<i64>>);

impl Histogram for TestHistogram {
    fn update(&self, value: i64) {
        let mut data = self.0.lock();
        data.push(value);
        data.sort_unstable();
    }

    fn count(&self) -> u64 {
        self.0.lock().len() as u64
    }

    fn quantile(&self, q: f64) -> Option<f64> {
        let data = self.0.lock();
        let rank = (q * data.len() as f64).ceil() as usize;
        rank.checked_sub(1).map(|i| data[i] as f64)
    }
}

#[test]
fn prometheus_empty_snapshot_and_replacing_payload() -> Result<()> {
    let metrics = MetricsRegistry::new();
    let reporter = PrometheusReporter::new();
    assert_eq!(reporter.render(&MetricsSnapshot::default()), "");
    metrics.register(&[], "jobs", counter(3))?;
    reporter.report(&metrics.snapshot())?;
    assert_eq!(
        reporter.last_rendered(),
        "# HELP jobs jobs\n# TYPE jobs counter\njobs 3\n"
    );
    metrics.unregister(&[], "jobs");
    reporter.report(&metrics.snapshot())?;
    assert!(reporter.last_rendered().is_empty());
    Ok(())
}

#[test]
fn prometheus_counters_gauges_and_labels_are_sorted_escaped_and_grouped() -> Result<()> {
    let registry = MetricsRegistry::new();
    registry.register(&["workers"], "load-avg", gauge(0.125))?;
    registry.register_with_labels(
        &[],
        "9.requests",
        labels(&[("zone", "z"), ("job-id", "b")]),
        counter(i64::MAX),
    )?;
    registry.register_with_labels(
        &[],
        "9.requests",
        labels(&[("zone", "a\\b\"c\nd"), ("job-id", "a")]),
        counter(42),
    )?;
    let reporter = PrometheusReporter::new();
    let expected = concat!(
        "# HELP _9_requests 9.requests\n",
        "# TYPE _9_requests counter\n",
        "_9_requests{job_id=\"a\",zone=\"a\\\\b\\\"c\\nd\"} 42\n",
        "_9_requests{job_id=\"b\",zone=\"z\"} 9223372036854775807\n",
        "# HELP workers_load_avg workers.load-avg\n",
        "# TYPE workers_load_avg gauge\n",
        "workers_load_avg 0.125\n",
    );
    assert_eq!(reporter.render(&registry.snapshot()), expected);
    reporter.report(&registry.snapshot())?;
    assert_eq!(reporter.last_rendered(), expected);
    Ok(())
}

#[test]
fn metric_help_and_special_float_values_follow_text_format() -> Result<()> {
    let registry = MetricsRegistry::new();
    registry.register(&[], "a\\b\nc", gauge(f64::NAN))?;
    registry.register(&[], "b", gauge(f64::NEG_INFINITY))?;
    registry.register(&[], "c:total", gauge(f64::INFINITY))?;
    assert_eq!(
        PrometheusReporter::new().render(&registry.snapshot()),
        concat!(
            "# HELP a_b_c a\\\\b\\nc\n# TYPE a_b_c gauge\na_b_c NaN\n",
            "# HELP b b\n# TYPE b gauge\nb -Inf\n",
            "# HELP c:total c:total\n# TYPE c:total gauge\nc:total +Inf\n",
        )
    );
    Ok(())
}

#[test]
fn histograms_use_flink_summary_quantiles_and_count() -> Result<()> {
    let registry = MetricsRegistry::new();
    let histogram = Arc::new(TestHistogram::default());
    for n in [4, 10, 2, 8] {
        histogram.update(n);
    }
    registry.register_with_labels(
        &[],
        "delay",
        labels(&[("zone", "west"), ("app", "a")]),
        Metric::Histogram(histogram),
    )?;
    assert_eq!(
        PrometheusReporter::new().render(&registry.snapshot()),
        concat!(
            "# HELP delay delay\n# TYPE delay summary\n",
            "delay{app=\"a\",quantile=\"0.5\",zone=\"west\"} 4\n",
            "delay{app=\"a\",quantile=\"0.75\",zone=\"west\"} 8\n",
            "delay{app=\"a\",quantile=\"0.95\",zone=\"west\"} 10\n",
            "delay{app=\"a\",quantile=\"0.98\",zone=\"west\"} 10\n",
            "delay{app=\"a\",quantile=\"0.99\",zone=\"west\"} 10\n",
            "delay{app=\"a\",quantile=\"0.999\",zone=\"west\"} 10\n",
            "delay_count{app=\"a\",zone=\"west\"} 4\n",
        )
    );
    Ok(())
}

#[test]
fn empty_histograms_do_not_invent_samples_or_overwrite_reserved_names() -> Result<()> {
    let registry = MetricsRegistry::new();
    registry.register_with_labels(
        &[],
        "lag",
        labels(&[("quantile", "raw")]),
        Metric::Histogram(Arc::new(TestHistogram::default())),
    )?;
    registry.register(&[], "lag_count", counter(7))?;
    assert_eq!(
        PrometheusReporter::new().render(&registry.snapshot()),
        concat!(
            "# HELP lag lag\n# TYPE lag summary\nlag_count{quantile_2=\"raw\"} 0\n",
            "# HELP lag_count_2 lag_count\n# TYPE lag_count_2 counter\nlag_count_2 7\n",
        )
    );
    Ok(())
}

#[test]
fn sanitized_name_collisions_are_deterministic_in_either_registration_order() -> Result<()> {
    let reporter = PrometheusReporter::new();
    let render = |names: [&str; 2]| -> Result<String> {
        let metrics = MetricsRegistry::new();
        for name in names {
            metrics.register_with_labels(
                &[],
                name,
                labels(&[("a.b", "2"), ("a-b", "1")]),
                counter(1),
            )?;
        }
        Ok(reporter.render(&metrics.snapshot()))
    };
    let text = render(["q-a", "q.a"])?;
    assert_eq!(text, render(["q.a", "q-a"])?);
    assert!(text.contains("q_a{a_b=\"1\",a_b_2=\"2\"} 1\n"));
    assert!(text.contains("q_a_2{a_b=\"1\",a_b_2=\"2\"} 1\n"));
    Ok(())
}

#[test]
fn telemetry_snapshot_freezes_readings_and_unregisters_only_matching_labels() -> Result<()> {
    let registry = MetricsRegistry::new();
    let live = Arc::new(AtomicI64::new(1));
    let tags = labels(&[("id", "X")]);
    registry.register_with_labels(
        &["task"],
        "rows",
        tags.clone(),
        Metric::Counter(live.clone()),
    )?;
    registry.register(&["task"], "rows", counter(2))?;
    assert!(registry.register(&["task"], "rows", counter(200)).is_err());
    let snapshot = registry.snapshot();
    live.inc(9);
    assert_eq!(snapshot.samples()[0].value, MetricValue::Counter(2));
    assert_eq!(snapshot.samples()[1].value, MetricValue::Counter(1));
    assert_eq!(
        registry.snapshot().samples()[1].value,
        MetricValue::Counter(10)
    );
    registry.unregister_with_labels(&["task"], "rows", &tags);
    assert_eq!(registry.snapshot().samples().len(), 1);
    Ok(())
}

#[test]
fn gauge_can_unregister_itself_while_being_sampled() -> Result<()> {
    let registry = Arc::new(MetricsRegistry::new());
    let handle = Arc::downgrade(&registry);
    registry.register(
        &[],
        "once",
        Metric::Gauge(Arc::new(move || {
            handle.upgrade().unwrap().unregister(&[], "once");
            42.0
        })),
    )?;
    assert_eq!(
        registry.snapshot().samples()[0].value,
        MetricValue::Gauge(42.0)
    );
    assert!(registry.snapshot().samples().is_empty());
    Ok(())
}

#[derive(Default, Clone)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn tracing_emits_configured_structured_fields() -> Result<()> {
    let metrics = MetricsRegistry::new();
    metrics.register_with_labels(&[], "rows", labels(&[("job", "test")]), counter(12))?;
    metrics.register(&[], "load", gauge(0.5))?;
    metrics.register(
        &[],
        "latency",
        Metric::Histogram(Arc::new(TestHistogram::default())),
    )?;
    let output = LogBuffer::default();
    let writer = output.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let mut reporter = TracingReporter::new();
    reporter.open(&ReporterConfig {
        prefix: "task.".into(),
        target: "audit".into(),
    })?;
    tracing::subscriber::with_default(subscriber, || reporter.report(&metrics.snapshot()))?;
    reporter.close()?;
    let log = String::from_utf8(output.0.lock().clone()).unwrap();
    assert_eq!(log.lines().count(), 3, "{log}");
    for field in [
        "INFO",
        "target=audit",
        "metric=task.rows",
        "value=12",
        "job",
        "value=0.5",
        "count=0",
    ] {
        assert!(log.contains(field), "missing {field} in {log}");
    }
    Ok(())
}

type Events = Arc<Mutex<Vec<String>>>;

struct Probe {
    name: &'static str,
    events: Events,
    fail: Option<&'static str>,
}

impl Probe {
    fn boxed(
        name: &'static str,
        events: &Events,
        fail: Option<&'static str>,
    ) -> Box<dyn MetricReporter> {
        Box::new(Self {
            name,
            events: events.clone(),
            fail,
        })
    }

    fn record(&self, op: &str) -> Result<()> {
        self.events.lock().push(format!("{} {op}", self.name));
        if self.fail == Some(op) {
            return Err(RhError::new(ErrorCode::Io, op));
        }
        Ok(())
    }
}

impl MetricReporter for Probe {
    fn name(&self) -> &str {
        self.name
    }
    fn open(&mut self, _: &ReporterConfig) -> Result<()> {
        self.record("open")
    }
    fn report(&self, snapshot: &MetricsSnapshot) -> Result<()> {
        assert_eq!(snapshot.samples()[0].value, MetricValue::Gauge(1.0));
        self.record("report")
    }
    fn close(&mut self) -> Result<()> {
        self.record("close")
    }
}

#[test]
fn fan_out_samples_once_and_attempts_all_reporters_on_error() -> Result<()> {
    let metrics = MetricsRegistry::new();
    let reads = Arc::new(AtomicI64::new(0));
    let calls = reads.clone();
    metrics.register(
        &[],
        "load",
        Metric::Gauge(Arc::new(move || {
            (calls.fetch_add(1, Ordering::SeqCst) + 1) as f64
        })),
    )?;
    let events = Events::default();
    let mut registry = ReporterRegistry::new();
    let config = ReporterConfig::default();
    registry.register(Probe::boxed("a", &events, Some("report")), &config)?;
    registry.register(Probe::boxed("b", &events, Some("close")), &config)?;
    let reporter = PrometheusReporter::new();
    registry.register(Box::new(reporter.clone()), &config)?;

    let results = registry.report_all(&metrics);
    assert_eq!(results.len(), 3);
    assert!(results["a"].is_err());
    assert!(results["b"].is_ok());
    assert!(results["prometheus"].is_ok());
    assert!(reporter.last_rendered().ends_with("load 1\n"));
    assert_eq!(reads.count(), 1);

    assert!(registry.unregister("a")?);
    assert!(!registry.unregister("a")?);
    let closed = registry.close_all();
    assert_eq!(closed.len(), 2);
    assert!(closed["b"].is_err());
    assert!(closed["prometheus"].is_ok());
    assert!(registry.close_all().is_empty());
    assert!(registry.report_all(&metrics).is_empty());
    assert_eq!(reads.count(), 1);
    assert_eq!(
        *events.lock(),
        ["a open", "b open", "a report", "b report", "a close", "b close"]
    );
    Ok(())
}

#[test]
fn duplicate_names_and_failed_open_leave_registry_unchanged() -> Result<()> {
    let events = Events::default();
    let mut registry = ReporterRegistry::new();
    let config = ReporterConfig::default();
    registry.register(Probe::boxed("a", &events, None), &config)?;
    assert!(registry
        .register(Probe::boxed("a", &events, None), &config)
        .is_err());
    assert!(registry
        .register(Probe::boxed("b", &events, Some("open")), &config)
        .is_err());
    drop(registry);
    assert_eq!(*events.lock(), ["a open", "b open", "a close"]);
    Ok(())
}

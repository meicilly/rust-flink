use flink_metrics::*;
use rh_common_error::{ErrorCode, Result};
use std::{
    f64::consts::TAU,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

const QUANTILES: [f64; 4] = [0.5, 0.95, 0.99, 0.999];

#[test]
fn million_log_normal_latencies() {
    // Fixed-seed xorshift64* uniforms in (0, 1], then Box-Muller. The median
    // is about 10 ms, with a long tail, expressed in integer microseconds.
    let mut seed = 0x1234_5678_9abc_def0_u64;
    let mut uniform = || {
        seed ^= seed >> 12;
        seed ^= seed << 25;
        seed ^= seed >> 27;
        let bits = seed.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 11;
        (bits + 1) as f64 / (1_u64 << 53) as f64
    };
    let hdr = HdrHistogram::default();
    let digest = TDigestHistogram::default();
    let mut exact = Vec::with_capacity(1_000_000);
    for _ in 0..1_000_000 {
        let normal = (-2.0 * uniform().ln()).sqrt() * (TAU * uniform()).cos();
        let micros = (10_000.0 * (1.1 * normal).exp()).round() as i64;
        exact.push(micros);
        hdr.update(micros);
        digest.update(micros);
    }
    exact.sort_unstable();
    for (name, snapshot) in [("HDR", hdr.snapshot()), ("T-Digest", digest.snapshot())] {
        assert_eq!(snapshot.count, 1_000_000);
        assert_eq!(snapshot.statistics.min, exact[0]);
        assert_eq!(snapshot.statistics.max, exact[999_999]);
        assert_eq!(
            snapshot.values().iter().map(|p| p.1).sum::<u64>(),
            snapshot.count
        );
        for (q, rank) in QUANTILES
            .into_iter()
            .zip([500_000, 950_000, 990_000, 999_000])
        {
            let expected = exact[rank - 1] as f64;
            let estimate = snapshot.get_quantile(q).unwrap();
            let error = (estimate - expected).abs() / expected;
            println!(
                "{name} q={q} exact={expected} estimate={estimate:.3} relative error={:.6}%",
                error * 100.0
            );
            assert!(error < 0.01, "{name} q={q}: {error}");
        }
    }
}

#[test]
fn hdr_precision_across_sub_bucket_boundaries_and_i64_range() -> Result<()> {
    let mut exact = vec![0, 1, i64::MAX];
    for bit in 1..63 {
        let n = 1_i64 << bit;
        exact.extend([n - 1, n, n + 1, n + n / 3]);
    }
    exact.sort_unstable();
    for digits in 1..=5 {
        let hdr = HdrHistogram::with_bounds(0, i64::MAX, digits)?;
        for &n in &exact {
            hdr.update(n);
        }
        let snapshot = hdr.snapshot();
        let bound = 10_f64.powi(-i32::from(digits));
        for (i, &value) in exact.iter().enumerate() {
            let q = (i as f64 + 0.5) / exact.len() as f64;
            let estimate = snapshot.get_quantile(q).unwrap();
            let error = (estimate - value as f64).abs();
            assert!(
                error <= value as f64 * bound,
                "digits={digits} value={value} estimate={estimate}"
            );
        }
        assert_eq!(hdr.get_quantile(0.0), Some(0.0));
        assert_eq!(hdr.get_quantile(1.0), Some(i64::MAX as f64));
    }
    Ok(())
}

#[test]
fn invalid_parameters_are_config_errors() {
    let config_error =
        |err: Option<rh_common_error::RhError>| assert_eq!(err.unwrap().code(), ErrorCode::Config);
    for digits in [0, 6, u8::MAX] {
        config_error(HdrHistogram::new(digits).err());
    }
    for (min, max) in [(-1, 10), (10, 10), (100, 1)] {
        config_error(HdrHistogram::with_bounds(min, max, 3).err());
    }
    for delta in [0.0, -10.0, f64::NAN, f64::INFINITY, f64::MAX] {
        config_error(TDigestHistogram::new(delta).err());
    }
    for (ns, buckets) in [(0, 1), (20, 0), (2, 3)] {
        let window = Duration::from_nanos(ns);
        config_error(SlidingWindowHdrHistogram::new(window, buckets).err());
        config_error(SlidingWindowTDigestHistogram::new(window, buckets).err());
    }
}

#[test]
fn empty_singleton_and_invalid_quantiles() -> Result<()> {
    let hdr = HdrHistogram::default();
    let digest = TDigestHistogram::default();
    let rolling_hdr =
        SlidingWindowHdrHistogram::with_clock(Duration::from_secs(1), 1, || Duration::ZERO)?;
    let rolling_digest =
        SlidingWindowTDigestHistogram::with_clock(Duration::from_secs(1), 1, || Duration::ZERO)?;
    for h in [
        &hdr as &dyn HistogramWithStatistics,
        &digest,
        &rolling_hdr,
        &rolling_digest,
    ] {
        assert_eq!(h.count(), 0);
        assert_eq!(h.quantile(0.5), None);
        let empty = h.snapshot();
        assert_eq!(
            empty.statistics,
            HistogramStatistics {
                sum: 0,
                min: 0,
                max: 0,
                mean: 0.0,
                stddev: 0.0
            }
        );
        assert!(empty.values().is_empty());
        h.update(123_456_789);
        assert_eq!(h.count(), 1);
        assert_eq!(h.min(), 123_456_789);
        assert_eq!(h.max(), 123_456_789);
        assert_eq!(h.mean(), 123_456_789.0);
        assert_eq!(h.stddev(), 0.0);
        let snapshot = h.snapshot();
        for q in [0.0, 0.1234, 0.5, 0.999, 1.0] {
            assert_eq!(empty.get_quantile(q), None);
            assert_eq!(h.get_quantile(q), Some(123_456_789.0));
            assert_eq!(snapshot.get_quantile(q), h.quantile(q));
        }
        for q in [-1.0, 1.001, f64::INFINITY, f64::NAN] {
            assert_eq!(h.quantile(q), None);
            assert_eq!(snapshot.get_quantile(q), None);
        }
    }
    Ok(())
}

#[test]
fn hdr_clamps_before_counting_and_digest_retains_signed_values() -> Result<()> {
    let hdr = HdrHistogram::with_bounds(0, 100, 2)?;
    let digest = TDigestHistogram::new(100.0)?;
    let values = [i64::MIN, -7, 0, 10, i64::MAX];
    for n in values {
        hdr.update(n);
        digest.update(n);
    }
    assert_eq!(hdr.snapshot().values(), &[(0.0, 3), (10.0, 1), (100.0, 1)]);
    assert_eq!((hdr.min(), hdr.max(), hdr.mean()), (0, 100, 22.0));
    assert_eq!(hdr.statistics().sum, 110);
    assert_eq!(hdr.quantile(0.5), Some(0.0));
    assert_eq!((digest.min(), digest.max()), (i64::MIN, i64::MAX));
    assert_eq!(digest.statistics().sum, 2);
    assert!(digest.stddev().is_finite());
    for (q, n) in [0.0, 0.4, 0.5, 0.8, 1.0].into_iter().zip(values) {
        assert_eq!(digest.quantile(q), Some(n as f64));
    }
    let default = HdrHistogram::default();
    for n in [-1, 0, i64::MAX] {
        default.update(n);
    }
    assert_eq!((default.min(), default.max()), (1, 3_600_000_000_000));
    assert_eq!(default.statistics().sum, 3_600_000_000_002);
    Ok(())
}

fn clock(now: &Arc<AtomicU64>) -> impl Fn() -> Duration {
    let now = Arc::clone(now);
    move || Duration::from_nanos(now.load(Ordering::Relaxed))
}

#[test]
fn sliding_windows_expire_spikes_on_reads_and_after_idle_gaps() -> Result<()> {
    let now = Arc::new(AtomicU64::new(0));
    let duration = Duration::from_nanos(100);
    let hdr = SlidingWindowHdrHistogram::with_clock(duration, 4, clock(&now))?;
    let digest = SlidingWindowTDigestHistogram::with_clock(duration, 4, clock(&now))?;
    for h in [&hdr as &dyn HistogramWithStatistics, &digest] {
        now.store(0, Ordering::Relaxed);
        for _ in 0..100 {
            h.update(100_000);
        }
        now.store(25, Ordering::Relaxed);
        for _ in 0..10 {
            h.update(12);
        }
        now.store(99, Ordering::Relaxed);
        let spike = h.snapshot();
        assert_eq!(spike.count, 110);
        now.store(100, Ordering::Relaxed);
        assert_eq!(h.count(), 10);
        assert_eq!(
            (h.min(), h.max(), h.mean(), h.stddev()),
            (12, 12, 12.0, 0.0)
        );
        assert_eq!(h.statistics().sum, 120);
        for q in QUANTILES {
            assert!(spike.get_quantile(q).unwrap() > 99_900.0);
            assert_eq!(h.quantile(q), Some(12.0));
        }
        now.store(125, Ordering::Relaxed);
        assert_eq!(h.quantile(0.5), None);
        assert_eq!(h.count(), 0);
        h.update(23);
        now.store(u64::MAX, Ordering::Relaxed);
        h.update(7);
        assert_eq!(h.count(), 1);
        assert_eq!(h.quantile(1.0), Some(7.0));
    }
    Ok(())
}

#[test]
fn window_merge_preserves_age_and_fractional_bucket_boundaries() -> Result<()> {
    let now = Arc::new(AtomicU64::new(0));
    let window = Duration::from_nanos(10);
    let hdr = || SlidingWindowHdrHistogram::with_clock(window, 3, clock(&now));
    let digest = || SlidingWindowTDigestHistogram::with_clock(window, 3, clock(&now));
    let (a, b, c, d) = (hdr()?, hdr()?, digest()?, digest()?);
    now.store(3, Ordering::Relaxed);
    b.update(100);
    d.update(100);
    now.store(4, Ordering::Relaxed);
    b.update(2);
    d.update(2);
    now.store(9, Ordering::Relaxed);
    a.update(6);
    c.update(6);
    a.merge(&b)?;
    c.merge(&d)?;
    for h in [&a as &dyn HistogramWithStatistics, &c] {
        assert_eq!(h.count(), 3);
        assert_eq!(h.quantile(0.5), Some(6.0));
    }
    now.store(10, Ordering::Relaxed);
    for h in [&a as &dyn HistogramWithStatistics, &c] {
        assert_eq!(h.count(), 2);
        assert_eq!(h.statistics().sum, 8);
        assert!((h.stddev() - 8.0_f64.sqrt()).abs() < 1e-12);
    }
    now.store(14, Ordering::Relaxed);
    assert_eq!(a.count(), 1);
    assert_eq!(c.count(), 1);
    assert_eq!(b.count(), 0);
    assert_eq!(d.count(), 0);
    a.reset();
    c.reset();
    assert_eq!((a.count(), c.count()), (0, 0));
    Ok(())
}

#[test]
fn merging_compressed_distributions_preserves_moments_and_source() -> Result<()> {
    let (hdr, hdr_odd) = (HdrHistogram::default(), HdrHistogram::default());
    let (digest, digest_odd) = (TDigestHistogram::default(), TDigestHistogram::default());
    for n in 1..=50_000 {
        if n % 2 == 0 {
            hdr.update(n);
            digest.update(n);
        } else {
            hdr_odd.update(n);
            digest_odd.update(n);
        }
    }
    let before = digest_odd.snapshot();
    hdr.merge(&hdr_odd)?;
    digest.merge(&digest_odd)?;
    assert_eq!(hdr_odd.count(), 25_000);
    assert_eq!(digest_odd.snapshot(), before);
    for h in [&hdr as &dyn HistogramWithStatistics, &digest] {
        assert_eq!(h.count(), 50_000);
        assert_eq!((h.min(), h.max(), h.mean()), (1, 50_000, 25_000.5));
        let expected_stddev = (50_000.0_f64 * 50_001.0 / 12.0).sqrt();
        assert!((h.stddev() - expected_stddev).abs() < 1e-8);
        assert_eq!(h.statistics().sum, 1_250_025_000);
        for q in QUANTILES {
            let expected = q * 50_000.0;
            assert!((h.quantile(q).unwrap() / expected - 1.0).abs() < 0.001);
        }
    }
    let saved_hdr = hdr.snapshot();
    let saved_digest = digest.snapshot();
    assert_eq!(
        hdr.merge(&HdrHistogram::new(4)?).unwrap_err().code(),
        ErrorCode::Config
    );
    assert_eq!(
        digest
            .merge(&TDigestHistogram::new(10.0)?)
            .unwrap_err()
            .code(),
        ErrorCode::Config
    );
    assert_eq!(hdr.snapshot(), saved_hdr);
    assert_eq!(digest.snapshot(), saved_digest);
    hdr.reset();
    digest.reset();
    assert_eq!(hdr.count(), 0);
    assert_eq!(digest.count(), 0);
    assert_eq!(saved_hdr.count, 50_000);
    assert_eq!(saved_digest.count, 50_000);
    assert_eq!(hdr.quantile(0.5), None);
    assert_eq!(digest.quantile(0.5), None);
    Ok(())
}

#[test]
fn large_integer_moments_survive_updates_and_merges() -> Result<()> {
    let hdr = HdrHistogram::with_bounds(0, i64::MAX, 5)?;
    let a = TDigestHistogram::default();
    let b = TDigestHistogram::default();
    for offset in 0..3 {
        hdr.update(i64::MAX - offset);
        if offset < 2 {
            a.update(i64::MIN + offset);
        } else {
            b.update(i64::MIN + offset);
        }
    }
    a.merge(&b)?;
    assert_eq!(hdr.statistics().sum, 3 * i128::from(i64::MAX) - 3);
    assert_eq!(a.statistics().sum, 3 * i128::from(i64::MIN) + 3);
    assert_eq!(hdr.stddev(), 1.0);
    assert_eq!(a.stddev(), 1.0);
    a.reset();
    a.update(i64::MIN);
    a.update(i64::MAX);
    assert_eq!(a.mean(), -0.5);
    Ok(())
}

#[test]
fn concurrent_updates_and_snapshots_are_consistent() -> Result<()> {
    let hdr = HdrHistogram::default();
    let digest = TDigestHistogram::default();
    let rolling_hdr =
        SlidingWindowHdrHistogram::with_clock(Duration::from_secs(1), 4, || Duration::ZERO)?;
    let rolling_digest =
        SlidingWindowTDigestHistogram::with_clock(Duration::from_secs(1), 4, || Duration::ZERO)?;
    for h in [
        &hdr as &dyn HistogramWithStatistics,
        &digest,
        &rolling_hdr,
        &rolling_digest,
    ] {
        std::thread::scope(|scope| {
            let start = Arc::new(std::sync::Barrier::new(5));
            for _ in 0..4 {
                let start = start.clone();
                scope.spawn(move || {
                    start.wait();
                    for _ in 0..5_000 {
                        h.update(17);
                    }
                });
            }
            start.wait();
            for _ in 0..10 {
                let s = h.snapshot();
                assert_eq!(s.values().iter().map(|p| p.1).sum::<u64>(), s.count);
                assert_eq!(s.statistics.sum, i128::from(s.count) * 17);
                assert_eq!(s.get_quantile(0.99), (s.count != 0).then_some(17.0));
                std::thread::yield_now();
            }
        });
        assert_eq!(h.count(), 20_000);
        assert_eq!(h.statistics().sum, 340_000);
        assert_eq!(h.stddev(), 0.0);
    }
    Ok(())
}

#[test]
fn digest_centroids_stay_bounded_and_monotone_with_repeated_values() -> Result<()> {
    for delta in [10.0, 37.5, 200.0] {
        let h = TDigestHistogram::new(delta)?;
        for n in 0..40_000 {
            h.update((n % 500) - 250);
        }
        let s = h.snapshot();
        // Adjacent greedy clusters span more than one K1 unit; the range
        // of the scale is 2 * delta, plus the two protected end points.
        assert!(s.values().len() <= 4 * delta.ceil() as usize + 4);
        assert_eq!(s.values().iter().map(|p| p.1).sum::<u64>(), 40_000);
        assert!(s.values().windows(2).all(|w| w[0].0 <= w[1].0));
        let mut last = -250.0;
        for i in 0..=1000 {
            let estimate = s.get_quantile(i as f64 / 1000.0).unwrap();
            assert!((last..=249.0).contains(&estimate));
            last = estimate;
        }
    }
    Ok(())
}

fn register_both_paths<H: HistogramWithStatistics + 'static>(
    registry: &MetricsRegistry,
    shared: &MetricsRegistry,
    name: &str,
    histogram: H,
) -> Result<()> {
    let h = Arc::new(histogram);
    for n in [7, 3, 5] {
        h.update(n);
    }
    registry.register_histogram_with_labels(
        &["task"],
        name,
        Labels::from([("worker".into(), "a".into())]),
        Arc::clone(&h),
    )?;
    shared.register(&["task"], name, Metric::Histogram(h))
}

#[tokio::test]
async fn reporter_snapshots_include_all_histogram_types() -> Result<()> {
    let registry = MetricsRegistry::new();
    let shared = MetricsRegistry::new();
    let window = Duration::from_secs(60);
    register_both_paths(&registry, &shared, "hdr", HdrHistogram::default())?;
    register_both_paths(&registry, &shared, "digest", TDigestHistogram::default())?;
    register_both_paths(
        &registry,
        &shared,
        "rolling_hdr",
        SlidingWindowHdrHistogram::with_clock(window, 6, || Duration::ZERO)?,
    )?;
    register_both_paths(
        &registry,
        &shared,
        "rolling_digest",
        SlidingWindowTDigestHistogram::with_clock(window, 6, || Duration::ZERO)?,
    )?;

    let snapshot = registry.snapshot();
    assert_eq!(snapshot.samples().len(), 4);
    let bare = shared.snapshot();
    assert_eq!(bare.samples().len(), 4);
    for (rich, telemetry) in snapshot.samples().iter().zip(bare.samples()) {
        assert_eq!(rich.name, telemetry.name);
        assert_eq!(rich.value, telemetry.value);
    }
    let text = PrometheusReporter::new().render(&snapshot);
    let lines = StatsDReporter::new(StatsDReporterConfig::default())?.format_lines(&snapshot);
    let jmx = JmxReporter::default();
    jmx.report(&snapshot)?;
    let otlp = OpenTelemetryReporter::new(OpenTelemetryReporterConfig::default())?
        .payload(&snapshot)
        .await;
    let metrics = otlp["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
        .as_array()
        .unwrap();
    assert_eq!(metrics.len(), 4);
    for name in ["hdr", "digest", "rolling_hdr", "rolling_digest"] {
        assert!(text.contains(&format!(
            "task_{name}{{quantile=\"0.999\",worker=\"a\"}} 7\n"
        )));
        assert!(text.contains(&format!("task_{name}_sum{{worker=\"a\"}} 15\n")));
        assert!(text.contains(&format!("task_{name}_count{{worker=\"a\"}} 3\n")));
        for field in ["p50:5", "p95:7", "p99:7", "p999:7", "stddev:2", "mean:5"] {
            assert!(lines.contains(&format!("task.{name}.{field}|g|#worker:a")));
        }
        let bean = jmx
            .server()
            .get(&format!("org.apache.flink.task:name={name},worker=a"))
            .unwrap();
        assert_eq!(bean.mbean_type, JmxMBeanType::Histogram);
        assert_eq!(bean.attributes["Count"], JmxAttributeValue::Unsigned(3));
        assert_eq!(bean.attributes["Min"], JmxAttributeValue::Long(3));
        assert_eq!(bean.attributes["StdDev"], JmxAttributeValue::Double(2.0));
        assert_eq!(
            bean.attributes["999thPercentile"],
            JmxAttributeValue::Double(7.0)
        );
        let metric = metrics
            .iter()
            .find(|m| m["name"] == format!("task.{name}"))
            .unwrap();
        let point = &metric["summary"]["dataPoints"][0];
        assert_eq!(point["sum"], 15.0);
        assert_eq!(point["count"], "3");
        let values = &point["quantileValues"];
        assert_eq!(values[0]["value"], 3);
        assert_eq!(values[6]["quantile"], 0.999);
        assert_eq!(values[6]["value"], 7.0);
        assert_eq!(values[7]["value"], 7);
    }
    Ok(())
}

#[test]
fn registry_reads_each_window_once_and_freezes_expiration() -> Result<()> {
    let tick = Arc::new(AtomicU64::new(0));
    let next = || {
        let tick = tick.clone();
        move || Duration::from_nanos(tick.fetch_add(1, Ordering::Relaxed))
    };
    let window = Duration::from_nanos(4);
    let hdr = SlidingWindowHdrHistogram::with_bounds_and_clock(window, 1, 0, 10, 4, next())?;
    let digest =
        SlidingWindowTDigestHistogram::with_compression_and_clock(window, 1, 50.0, next())?;
    let registry = MetricsRegistry::new();
    let histograms: [Arc<dyn HistogramWithStatistics>; 2] = [Arc::new(hdr), Arc::new(digest)];
    for (name, h) in ["hdr", "digest"].into_iter().zip(histograms) {
        h.update(7);
        registry.register_histogram(&[], name, h)?;
    }
    let frozen = registry.snapshot();
    assert_eq!(tick.load(Ordering::Relaxed), 4);
    for sample in registry.snapshot().samples() {
        assert_eq!(
            sample.value,
            MetricValue::Histogram {
                count: 0,
                quantiles: vec![]
            }
        );
    }
    for sample in frozen.readings() {
        let ReadingValue::Histogram {
            count,
            quantiles,
            statistics: Some(stats),
        } = sample.value
        else {
            panic!("missing frozen histogram");
        };
        assert_eq!((count, stats.sum), (1, 7));
        assert_eq!(quantiles.len(), 6);
        assert!(quantiles.iter().all(|&(_, value)| value == 7.0));
    }
    Ok(())
}

#[test]
fn self_merge_checks_count_overflow_before_mutating() -> Result<()> {
    let hdr = HdrHistogram::default();
    let digest = TDigestHistogram::default();
    hdr.update(5);
    digest.update(5);
    for _ in 0..63 {
        hdr.merge(&hdr)?;
        digest.merge(&digest)?;
    }
    assert_eq!(hdr.merge(&hdr).unwrap_err().code(), ErrorCode::State);
    assert_eq!(digest.merge(&digest).unwrap_err().code(), ErrorCode::State);
    for h in [&hdr as &dyn HistogramWithStatistics, &digest] {
        assert_eq!(h.count(), 1 << 63);
        assert_eq!(h.statistics().sum, 5_i128 << 63);
        assert_eq!(h.quantile(0.999), Some(5.0));
    }
    Ok(())
}

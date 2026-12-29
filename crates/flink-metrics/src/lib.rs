//! Flink 2.0.0 metric reporters backed by `rh-common-telemetry`.
//!
//! Register live metrics with [`MetricsRegistry`]. Each call to
//! [`ReporterRegistry::report_all`] reads one snapshot for all reporters.
//!
//! [`HdrHistogram`] bounds the relative error of positive latency values.
//! [`TDigestHistogram`] accepts signed values and concentrates precision in
//! the tails. Their sliding-window variants keep only recent time buckets.
//! Import [`Histogram`] for updates and [`HistogramWithStatistics`] for
//! snapshots, including weighted values and sample standard deviation.
//!
//! ```
//! use flink_metrics::{HdrHistogram, Histogram, HistogramWithStatistics, MetricsRegistry};
//! use std::sync::Arc;
//!
//! let metrics = MetricsRegistry::new();
//! let latency = Arc::new(HdrHistogram::default());
//! metrics.register_histogram(&["task"], "latency_us", Arc::clone(&latency))?;
//! latency.update(250);
//! let snapshot = latency.snapshot();
//! assert_eq!(snapshot.get_quantile(0.999), Some(250.0));
//! assert_eq!(snapshot.statistics.sum, 250);
//! # Ok::<(), rh_common_error::RhError>(())
//! ```

mod hdr_histogram;
mod histogram;
mod http;
mod jmx_reporter;
mod object_name;
mod otel_reporter;
mod prometheus;
mod prometheus_exporter;
mod reporter;
mod sliding_window;
mod snapshot;
mod statsd_reporter;
mod tdigest_histogram;
mod tracing_reporter;

pub use hdr_histogram::{HdrHistogram, SlidingWindowHdrHistogram};
pub use histogram::{
    FlinkHistogram, HistogramSnapshot, HistogramStatistics, HistogramWithStatistics,
};
pub use jmx_reporter::{
    JmxAttributeValue, JmxHttpBridge, JmxMBean, JmxMBeanServer, JmxMBeanType, JmxReporter,
    JmxReporterConfig,
};
pub use object_name::ObjectName;
pub use otel_reporter::{OpenTelemetryReporter, OpenTelemetryReporterConfig};
pub use prometheus::PrometheusReporter;
pub use prometheus_exporter::{PrometheusExporterConfig, PrometheusHttpExporter};
pub use reporter::{MetricReporter, ReporterConfig, ReporterRegistry, ReporterResults};
pub use rh_common_telemetry::{Counter, Gauge, Histogram, Metric, MetricRegistry};
pub use snapshot::{
    Labels, Meter, MetricReading, MetricSample, MetricValue, MetricsRegistry, MetricsSnapshot,
    ReadingValue,
};
pub use statsd_reporter::{StatsDReporter, StatsDReporterConfig, StatsDTagFormat};
pub use tdigest_histogram::{SlidingWindowTDigestHistogram, TDigestHistogram};
pub use tracing_reporter::TracingReporter;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod reporter_tests;

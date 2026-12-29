use crate::{
    HistogramSnapshot, HistogramStatistics, HistogramWithStatistics, Metric, MetricRegistry,
};
use parking_lot::RwLock;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::BTreeMap, sync::Arc};

pub type Labels = BTreeMap<String, String>;

// The same quantiles as Flink's HistogramSummaryProxy.
const QUANTILES: [f64; 6] = [0.5, 0.75, 0.95, 0.98, 0.99, 0.999];

/// A captured reading, independent of subsequent updates to the live metric.
#[derive(Clone, Debug, PartialEq)]
pub enum MetricValue {
    Counter(i64),
    Gauge(f64),
    Histogram {
        count: u64,
        quantiles: Vec<(f64, f64)>,
    },
}

impl MetricValue {
    fn read(metric: &Metric) -> Self {
        match metric {
            Metric::Counter(counter) => Self::Counter(counter.count()),
            Metric::Gauge(gauge) => Self::Gauge(gauge.value()),
            Metric::Histogram(histogram) => Self::Histogram {
                count: histogram.count(),
                quantiles: QUANTILES
                    .into_iter()
                    .filter_map(|q| histogram.quantile(q).map(|v| (q, v)))
                    .collect(),
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct MetricSample {
    /// Dot-separated scope followed by the registered metric name.
    pub name: String,
    pub labels: Labels,
    pub value: MetricValue,
}

/// A Flink meter provides both a running event count and events per second.
pub trait Meter: Send + Sync {
    fn count(&self) -> i64;
    fn rate(&self) -> f64;
}

/// A scoped reading for reporters that need the full Flink metric type.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MetricReading<'a> {
    pub scoped_name: &'a str,
    pub scope: &'a str,
    pub name: &'a str,
    pub labels: &'a Labels,
    pub value: ReadingValue<'a>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ReadingValue<'a> {
    Counter(i64),
    Gauge(f64),
    Meter {
        count: i64,
        rate: f64,
    },
    Histogram {
        count: u64,
        quantiles: &'a [(f64, f64)],
        /// Only available when the source supplies more than quantiles.
        statistics: Option<&'a HistogramStatistics>,
    },
}

// Keep the original MetricValue enum exhaustively matchable and MetricSample
// constructible by downstream callers. Extra data is frozen in the same pass.
#[derive(Clone, Debug, PartialEq)]
enum Extra {
    None,
    Meter(i64),
    Histogram(Box<HistogramStatistics>),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct MetricsSnapshot {
    samples: Vec<MetricSample>,
    metadata: Vec<(usize, Extra)>,
}

impl MetricsSnapshot {
    /// Samples are ordered by scoped name and then by label set. In this
    /// compatibility view a meter is a gauge of its rate.
    pub fn samples(&self) -> &[MetricSample] {
        &self.samples
    }

    /// Iterate without re-reading live metrics or splitting dotted metric names.
    pub fn readings(&self) -> impl Iterator<Item = MetricReading<'_>> {
        self.samples
            .iter()
            .zip(&self.metadata)
            .map(|(sample, (offset, extra))| {
                let value = match &sample.value {
                    MetricValue::Counter(n) => ReadingValue::Counter(*n),
                    MetricValue::Gauge(rate) => match extra {
                        Extra::Meter(count) => ReadingValue::Meter {
                            count: *count,
                            rate: *rate,
                        },
                        _ => ReadingValue::Gauge(*rate),
                    },
                    MetricValue::Histogram { count, quantiles } => ReadingValue::Histogram {
                        count: *count,
                        quantiles,
                        statistics: match extra {
                            Extra::Histogram(stats) => Some(stats),
                            _ => None,
                        },
                    },
                };
                MetricReading {
                    scoped_name: &sample.name,
                    scope: &sample.name[..offset.saturating_sub(1)],
                    name: &sample.name[*offset..],
                    labels: &sample.labels,
                    value,
                }
            })
    }
}

enum Source {
    Telemetry(Metric),
    Meter(Arc<dyn Meter>),
    Histogram(Box<dyn Fn() -> HistogramSnapshot + Send + Sync>),
}

struct Registration {
    name_offset: usize,
    source: Source,
}

impl Registration {
    fn read(&self) -> (MetricValue, Extra) {
        match &self.source {
            Source::Telemetry(metric) => (MetricValue::read(metric), Extra::None),
            Source::Meter(meter) => (
                MetricValue::Gauge(meter.rate()),
                Extra::Meter(meter.count()),
            ),
            Source::Histogram(capture) => {
                let snapshot = capture();
                let value = MetricValue::Histogram {
                    count: snapshot.count,
                    quantiles: QUANTILES
                        .into_iter()
                        .filter_map(|q| snapshot.get_quantile(q).map(|v| (q, v)))
                        .collect(),
                };
                (value, Extra::Histogram(Box::new(snapshot.statistics)))
            }
        }
    }
}

/// Flink group variables conventionally have names like `<job_name>`.
pub(crate) fn variable_name(key: &str) -> &str {
    key.strip_prefix('<')
        .and_then(|s| s.strip_suffix('>'))
        .unwrap_or(key)
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct MetricId {
    name: String,
    labels: Labels,
}

impl MetricId {
    fn new(scope: &[&str], name: &str, labels: Labels) -> Self {
        let name = if scope.is_empty() {
            name.to_owned()
        } else {
            format!("{}.{name}", scope.join("."))
        };
        Self { name, labels }
    }
}

/// A snapshot-capable implementation of the shared telemetry registry.
/// A name may be registered for multiple distinct label sets.
#[derive(Default)]
pub struct MetricsRegistry {
    live: RwLock<BTreeMap<MetricId, Arc<Registration>>>,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_with_labels(
        &self,
        scope: &[&str],
        name: &str,
        labels: Labels,
        metric: Metric,
    ) -> Result<()> {
        self.insert(scope, name, labels, Source::Telemetry(metric))
    }

    pub fn register_meter(&self, scope: &[&str], name: &str, meter: Arc<dyn Meter>) -> Result<()> {
        self.register_meter_with_labels(scope, name, Labels::new(), meter)
    }

    pub fn register_meter_with_labels(
        &self,
        scope: &[&str],
        name: &str,
        labels: Labels,
        meter: Arc<dyn Meter>,
    ) -> Result<()> {
        self.insert(scope, name, labels, Source::Meter(meter))
    }

    /// Retain a histogram's statistics and read all quantiles atomically.
    /// The shared [`Metric::Histogram`] path only exposes count and quantiles.
    pub fn register_histogram<H: HistogramWithStatistics + ?Sized + 'static>(
        &self,
        scope: &[&str],
        name: &str,
        histogram: Arc<H>,
    ) -> Result<()> {
        self.register_histogram_with_labels(scope, name, Labels::new(), histogram)
    }

    pub fn register_histogram_with_labels<H: HistogramWithStatistics + ?Sized + 'static>(
        &self,
        scope: &[&str],
        name: &str,
        labels: Labels,
        histogram: Arc<H>,
    ) -> Result<()> {
        // Accept both concrete Arcs (including Arc::clone(&flink_histogram))
        // and heterogeneous collections of Arc<dyn HistogramWithStatistics>.
        let capture = Box::new(move || histogram.snapshot());
        self.insert(scope, name, labels, Source::Histogram(capture))
    }

    fn insert(&self, scope: &[&str], name: &str, labels: Labels, source: Source) -> Result<()> {
        if name.is_empty() {
            return Err(RhError::new(ErrorCode::Config, "empty metric name"));
        }
        let id = MetricId::new(scope, name, labels);
        let mut live = self.live.write();
        if live.contains_key(&id) {
            return Err(RhError::new(
                ErrorCode::Config,
                format!("duplicate metric {}", id.name),
            ));
        }
        let name_offset = id.name.len() - name.len();
        live.insert(
            id,
            Arc::new(Registration {
                name_offset,
                source,
            }),
        );
        Ok(())
    }

    pub fn unregister_with_labels(&self, scope: &[&str], name: &str, labels: &Labels) {
        self.live
            .write()
            .remove(&MetricId::new(scope, name, labels.clone()));
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        // User gauges can call back into this registry. Release the read lock
        // before invoking any telemetry methods.
        let live = self.live.read().clone();
        let (samples, metadata) = live
            .into_iter()
            .map(|(id, registration)| {
                let (value, extra) = registration.read();
                let sample = MetricSample {
                    name: id.name,
                    labels: id.labels,
                    value,
                };
                (sample, (registration.name_offset, extra))
            })
            .unzip();
        MetricsSnapshot { samples, metadata }
    }
}

impl MetricRegistry for MetricsRegistry {
    fn register(&self, scope: &[&str], name: &str, metric: Metric) -> Result<()> {
        self.register_with_labels(scope, name, Labels::new(), metric)
    }

    fn unregister(&self, scope: &[&str], name: &str) {
        self.unregister_with_labels(scope, name, &Labels::new());
    }
}

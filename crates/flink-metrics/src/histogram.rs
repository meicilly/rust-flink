//! Histogram statistics and the bounded, recent-sample Flink histogram.

use crate::Histogram;
use parking_lot::Mutex;
use std::collections::VecDeque;

/// All fields are zero until the first observation.
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramStatistics {
    pub sum: i128,
    pub min: i64,
    pub max: i64,
    pub mean: f64,
    pub stddev: f64,
}

/// A histogram that can freeze its quantiles and statistics in one read.
/// Use [`crate::MetricsRegistry::register_histogram`] to export both.
pub trait HistogramWithStatistics: Histogram {
    fn snapshot(&self) -> HistogramSnapshot;

    fn statistics(&self) -> HistogramStatistics {
        self.snapshot().statistics
    }

    fn get_quantile(&self, q: f64) -> Option<f64> {
        self.quantile(q)
    }

    /// See [`HistogramSnapshot::values`] for the weighted representation.
    fn values(&self) -> Vec<(f64, u64)> {
        self.snapshot().values
    }

    fn min(&self) -> i64 {
        self.statistics().min
    }

    fn max(&self) -> i64 {
        self.statistics().max
    }

    fn mean(&self) -> f64 {
        self.statistics().mean
    }

    fn stddev(&self) -> f64 {
        self.statistics().stddev
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Distribution {
    Recent,
    Hdr,
    TDigest,
}

/// Immutable, independent of later updates, resets and window rotations.
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramSnapshot {
    pub count: u64,
    pub statistics: HistogramStatistics,
    pub(crate) distribution: Distribution,
    pub(crate) values: Vec<(f64, u64)>,
}

impl HistogramSnapshot {
    /// Sorted (representative value, weight) pairs. These are occupied HDR
    /// buckets, digest centroids, or the latest samples for [`FlinkHistogram`].
    /// Only the latter can have a total weight smaller than `count`.
    pub fn values(&self) -> &[(f64, u64)] {
        &self.values
    }

    /// Returns None for an empty distribution or a quantile outside [0, 1].
    pub fn get_quantile(&self, q: f64) -> Option<f64> {
        match self.distribution {
            Distribution::Recent => {
                let rank = rank(self.values.len() as u64, q)?;
                Some(self.values[rank as usize - 1].0)
            }
            Distribution::Hdr => crate::hdr_histogram::quantile(
                self.values.iter().copied(),
                self.count,
                self.statistics.min,
                self.statistics.max,
                q,
            ),
            Distribution::TDigest => crate::tdigest_histogram::quantile(self, q),
        }
    }
}

pub(crate) fn rank(count: u64, q: f64) -> Option<u64> {
    if count == 0 || !(0.0..=1.0).contains(&q) {
        return None;
    }
    if q == 1.0 {
        return Some(count);
    }
    Some(((q * count as f64).ceil() as u64).clamp(1, count))
}

/// Welford's second moment with the parallel variance formula for merging
/// buckets. The sum and extrema always use the original integer observations.
#[derive(Clone, Copy, Default)]
pub(crate) struct Moments {
    pub count: u64,
    sum: i128,
    pub min: i64,
    pub max: i64,
    origin: i64,
    mean_offset: f64,
    m2: f64,
}

impl Moments {
    pub fn update(&mut self, value: i64) {
        if self.count == 0 {
            self.origin = value;
            self.min = value;
            self.max = value;
        }
        self.min = self.min.min(value);
        self.max = self.max.max(value);
        self.sum += i128::from(value);
        self.count += 1;
        // Center in integer space to retain small differences at large offsets.
        let offset = (i128::from(value) - i128::from(self.origin)) as f64;
        let delta = offset - self.mean_offset;
        self.mean_offset += delta / self.count as f64;
        self.m2 += delta * (offset - self.mean_offset);
    }

    pub fn merge(&mut self, other: &Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = *other;
            return;
        }
        let count = self.count + other.count;
        let shift = (i128::from(other.origin) - i128::from(self.origin)) as f64;
        let delta = shift + (other.mean_offset - self.mean_offset);
        let fraction = other.count as f64 / count as f64;
        self.m2 += other.m2 + delta * delta * self.count as f64 * fraction;
        self.mean_offset += delta * fraction;
        self.count = count;
        self.sum += other.sum;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
    }

    pub fn statistics(&self) -> HistogramStatistics {
        HistogramStatistics {
            sum: self.sum,
            min: self.min,
            max: self.max,
            mean: self.sum as f64 / self.count.max(1) as f64,
            // Sample standard deviation, as in Flink's descriptive statistics.
            stddev: (self.m2 / self.count.saturating_sub(1).max(1) as f64).sqrt(),
        }
    }

    pub fn snapshot(
        &self,
        distribution: Distribution,
        values: Vec<(f64, u64)>,
    ) -> HistogramSnapshot {
        HistogramSnapshot {
            count: self.count,
            statistics: self.statistics(),
            distribution,
            values,
        }
    }
}

#[derive(Default)]
struct State {
    recent: VecDeque<i64>,
    moments: Moments,
}

/// Register with [`crate::MetricsRegistry::register_histogram`] to retain the
/// sum and moments. The shared telemetry trait alone only exposes quantiles
/// and count. Quantiles use the latest `window_size` values (default 1024).
pub struct FlinkHistogram {
    window_size: usize,
    state: Mutex<State>,
}

impl Default for FlinkHistogram {
    fn default() -> Self {
        Self::new(1024)
    }
}

impl FlinkHistogram {
    /// A zero-sized window is rounded up to one observation.
    pub fn new(window_size: usize) -> Self {
        Self {
            window_size: window_size.max(1),
            state: Mutex::default(),
        }
    }
}

impl HistogramWithStatistics for FlinkHistogram {
    fn snapshot(&self) -> HistogramSnapshot {
        let state = self.state.lock();
        let moments = state.moments;
        let mut values: Vec<_> = state.recent.iter().map(|&v| (v as f64, 1)).collect();
        drop(state);
        values.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        moments.snapshot(Distribution::Recent, values)
    }

    fn statistics(&self) -> HistogramStatistics {
        self.state.lock().moments.statistics()
    }
}

impl Histogram for FlinkHistogram {
    fn update(&self, value: i64) {
        let mut state = self.state.lock();
        if state.recent.len() == self.window_size {
            state.recent.pop_front();
        }
        state.recent.push_back(value);
        state.moments.update(value);
    }

    fn count(&self) -> u64 {
        self.state.lock().moments.count
    }

    fn quantile(&self, q: f64) -> Option<f64> {
        let state = self.state.lock();
        let rank = rank(state.recent.len() as u64, q)?;
        let mut data: Vec<_> = state.recent.iter().copied().collect();
        drop(state);
        data.sort_unstable();
        Some(data[rank as usize - 1] as f64)
    }
}

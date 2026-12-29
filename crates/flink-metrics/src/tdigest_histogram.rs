//! Buffered merging t-digest with an arcsine (K1) scale.

use crate::{
    histogram::{rank, Distribution, Moments},
    sliding_window::{elapsed, Bucket, Window},
    Histogram, HistogramSnapshot, HistogramStatistics, HistogramWithStatistics,
};
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    f64::consts::{FRAC_PI_2, PI},
    time::Duration,
};

const DEFAULT_DELTA: f64 = 200.0;

#[derive(Clone)]
struct Digest {
    delta: f64,
    limit: usize,
    // The compressed prefix and pending unit-weight samples share one buffer.
    centroids: Vec<(f64, u64)>,
    backwards: bool,
    moments: Moments,
}

impl Digest {
    fn new(delta: f64) -> Result<Self> {
        if !(10.0..=1_000_000.0).contains(&delta) {
            return Err(RhError::new(
                ErrorCode::Config,
                "t-digest compression must be in 10..=1000000",
            ));
        }
        Ok(Self {
            delta,
            limit: 8 * delta.ceil() as usize,
            centroids: Vec::new(),
            backwards: false,
            moments: Moments::default(),
        })
    }

    fn compress(&mut self) {
        let c = &mut self.centroids;
        // Preserve the order of equal means with different weights.
        c.sort_by(|a, b| a.0.total_cmp(&b.0));
        if c.len() <= self.delta as usize {
            return;
        }

        // Alternate scan directions to avoid accumulating a bias in one tail.
        if self.backwards {
            c.reverse();
        }
        let n = self.moments.count as f64;
        let mut start = 0;
        let mut out = 0;
        let mut end = 0.0; // Keep the first and last centroids separate.
        for i in 1..c.len() {
            let (mean, weight) = c[i];
            let next_weight = c[out].1 + weight;
            if i + 1 < c.len() && (start + next_weight) as f64 <= end {
                c[out].0 += (mean - c[out].0) * (weight as f64 / next_weight as f64);
                c[out].1 = next_weight;
            } else {
                start += c[out].1;
                out += 1;
                c[out] = (mean, weight);
                // Normalize K1 to [-delta, delta] for extra tail resolution.
                // Invert k(q_start) + 1 only once per output centroid.
                let angle = (2.0 * start as f64 / n - 1.0).asin() + PI / (2.0 * self.delta);
                end = n * (1.0 + angle.min(FRAC_PI_2).sin()) / 2.0;
            }
        }
        c.truncate(out + 1);
        if self.backwards {
            c.reverse();
        }
        self.backwards = !self.backwards;
    }
}

impl Bucket for Digest {
    fn moments(&self) -> Moments {
        self.moments
    }

    fn update(&mut self, value: i64) {
        self.moments.update(value);
        self.centroids.push((value as f64, 1));
        if self.centroids.len() >= self.limit {
            self.compress();
        }
    }

    fn compatible(&self, other: &Self) -> bool {
        self.delta == other.delta
    }

    fn merge(&mut self, other: &Self) {
        self.moments.merge(&other.moments);
        self.centroids.extend_from_slice(&other.centroids);
        if self.centroids.len() >= self.limit {
            self.compress();
        }
    }

    fn into_snapshot(mut self) -> HistogramSnapshot {
        self.compress();
        self.moments.snapshot(Distribution::TDigest, self.centroids)
    }
}

// Interpolate between weighted centroid centers. Evaluating the center of
// the requested rank gives exactly Flink's nearest rank for unit weights.
pub(crate) fn quantile(snapshot: &HistogramSnapshot, q: f64) -> Option<f64> {
    let rank = rank(snapshot.count, q)?;
    if rank == 1 {
        return Some(snapshot.statistics.min as f64);
    }
    if rank == snapshot.count {
        return Some(snapshot.statistics.max as f64);
    }

    let target = rank as f64 - 0.5;
    let mut before = 0_u64;
    let mut left = (0.0, snapshot.statistics.min as f64);
    for &(mean, weight) in snapshot.values() {
        let center = before as f64 + weight as f64 * 0.5;
        if target <= center {
            let fraction = (target - left.0) / (center - left.0);
            // Use the closer endpoint as the origin, so that a unit-weight
            // sample next to a very large outlier is still returned exactly.
            let distance = mean - left.1;
            return Some(if fraction <= 0.5 {
                left.1 + distance * fraction
            } else {
                mean - distance * (1.0 - fraction)
            });
        }
        left = (center, mean);
        before += weight;
    }
    Some(snapshot.statistics.max as f64)
}

/// Dunning's merging t-digest for signed observations. Larger compression
/// factors retain more centroids, with the smallest clusters in the tails.
pub struct TDigestHistogram(Mutex<Digest>);

impl Default for TDigestHistogram {
    fn default() -> Self {
        Self::new(DEFAULT_DELTA).expect("valid default compression")
    }
}

impl TDigestHistogram {
    /// Compression must be finite and in 10..=1_000_000 (default 200).
    pub fn new(delta: f64) -> Result<Self> {
        Ok(Self(Mutex::new(Digest::new(delta)?)))
    }

    /// Merge weighted centroids and exact totals from a digest with equal
    /// compression. The source is unchanged.
    pub fn merge(&self, other: &Self) -> Result<()> {
        let source = other.0.lock().clone();
        self.0.lock().try_merge(&source)
    }

    pub fn reset(&self) {
        let mut digest = self.0.lock();
        digest.centroids.clear();
        digest.moments = Moments::default();
        digest.backwards = false;
    }
}

impl Histogram for TDigestHistogram {
    fn update(&self, value: i64) {
        self.0.lock().update(value);
    }

    fn count(&self) -> u64 {
        self.0.lock().moments.count
    }

    fn quantile(&self, q: f64) -> Option<f64> {
        self.snapshot().get_quantile(q)
    }
}

impl HistogramWithStatistics for TDigestHistogram {
    fn snapshot(&self) -> HistogramSnapshot {
        let digest = self.0.lock().clone();
        digest.into_snapshot()
    }

    fn statistics(&self) -> HistogramStatistics {
        self.0.lock().moments.statistics()
    }
}

/// Rolling t-digest with whole-bucket expiration on reads and writes. A
/// value may expire up to one bucket width before the full window elapses.
pub struct SlidingWindowTDigestHistogram(Window<Digest>);

impl SlidingWindowTDigestHistogram {
    pub fn new(window: Duration, buckets: usize) -> Result<Self> {
        Self::with_compression(window, buckets, DEFAULT_DELTA)
    }

    pub fn with_compression(window: Duration, buckets: usize, delta: f64) -> Result<Self> {
        Self::with_compression_and_clock(window, buckets, delta, elapsed)
    }

    /// Use a monotonic clock returning the time since a fixed origin.
    pub fn with_clock(
        window: Duration,
        buckets: usize,
        clock: impl Fn() -> Duration + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::with_compression_and_clock(window, buckets, DEFAULT_DELTA, clock)
    }

    /// Configure both the compression factor and the monotonic clock.
    pub fn with_compression_and_clock(
        window: Duration,
        buckets: usize,
        delta: f64,
        clock: impl Fn() -> Duration + Send + Sync + 'static,
    ) -> Result<Self> {
        Ok(Self(Window::new(
            window,
            buckets,
            Digest::new(delta)?,
            clock,
        )?))
    }

    /// Merge corresponding live buckets. Both clocks must use the same origin.
    pub fn merge(&self, other: &Self) -> Result<()> {
        self.0.merge(&other.0)
    }

    pub fn reset(&self) {
        self.0.reset();
    }
}

impl Histogram for SlidingWindowTDigestHistogram {
    fn update(&self, value: i64) {
        self.0.update(value);
    }

    fn count(&self) -> u64 {
        self.0.moments().count
    }

    fn quantile(&self, q: f64) -> Option<f64> {
        self.snapshot().get_quantile(q)
    }
}

impl HistogramWithStatistics for SlidingWindowTDigestHistogram {
    fn snapshot(&self) -> HistogramSnapshot {
        self.0.snapshot()
    }

    fn statistics(&self) -> HistogramStatistics {
        self.0.moments().statistics()
    }
}

//! Integer HDR histogram with power-of-two sub-buckets.

use crate::{
    histogram::{rank, Distribution, Moments},
    sliding_window::{elapsed, Bucket, Window},
    Histogram, HistogramSnapshot, HistogramStatistics, HistogramWithStatistics,
};
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use std::time::Duration;

const DEFAULT_MAX: i64 = 3_600_000_000_000;
const PAGE: usize = 256;

#[derive(Clone, Copy, PartialEq)]
struct Layout {
    min: i64,
    max: i64,
    bits: u32,
}

impl Layout {
    fn new(min: i64, max: i64, digits: u8) -> Result<Self> {
        if min < 0 || min >= max || !(1..=5).contains(&digits) {
            return Err(RhError::new(
                ErrorCode::Config,
                "HDR requires 0 <= min < max and 1 to 5 significant digits",
            ));
        }
        Ok(Self {
            min,
            max,
            bits: 10_u64.pow(digits.into()).next_power_of_two().ilog2(),
        })
    }

    // The first 2B values have unit resolution, B = 2^bits. Each subsequent
    // doubling of the range contributes B new bins, doubling their width.
    // Thus width / value <= 1/B <= 10^(-digits) for every non-unit bin.
    fn index(&self, value: u64) -> usize {
        let shift = (u64::BITS - value.leading_zeros()).saturating_sub(self.bits + 1);
        ((shift as usize) << self.bits) + (value >> shift) as usize
    }

    fn midpoint(&self, index: usize) -> i64 {
        let shift = (index >> self.bits).saturating_sub(1);
        let lower = ((index - (shift << self.bits)) as i64) << shift;
        lower + ((1_i64 << shift) >> 1)
    }
}

// Allocate pages only for observed ranges. In particular, a large outlier
// at five digits needn't allocate every intervening bin in every time slice.
#[derive(Clone)]
struct Hdr {
    layout: Layout,
    pages: Vec<Option<Box<[u64; PAGE]>>>,
    moments: Moments,
}

impl Hdr {
    fn new(layout: Layout) -> Self {
        Self {
            layout,
            moments: Moments::default(),
            pages: Vec::new(),
        }
    }

    fn values(&self) -> impl Iterator<Item = (f64, u64)> + '_ {
        let layout = self.layout;
        let (min, max) = (self.moments.min, self.moments.max);
        self.pages
            .iter()
            .enumerate()
            .filter_map(|(i, page)| page.as_ref().map(|counts| (i * PAGE, counts)))
            .flat_map(move |(start, counts)| {
                counts
                    .iter()
                    .enumerate()
                    .filter(|(_, weight)| **weight != 0)
                    .map(move |(offset, &weight)| {
                        let value = layout.midpoint(start + offset).clamp(min, max);
                        (value as f64, weight)
                    })
            })
    }

    fn snapshot(&self) -> HistogramSnapshot {
        self.moments
            .snapshot(Distribution::Hdr, self.values().collect())
    }
}

impl Bucket for Hdr {
    fn moments(&self) -> Moments {
        self.moments
    }

    fn update(&mut self, value: i64) {
        let value = value.clamp(self.layout.min, self.layout.max);
        let index = self.layout.index(value as u64);
        let page = index / PAGE;
        if self.pages.len() <= page {
            self.pages.resize_with(page + 1, || None);
        }
        let counts = self.pages[page].get_or_insert_with(|| Box::new([0; PAGE]));
        counts[index % PAGE] += 1;
        self.moments.update(value);
    }

    fn compatible(&self, other: &Self) -> bool {
        self.layout == other.layout
    }

    fn merge(&mut self, other: &Self) {
        if self.pages.len() < other.pages.len() {
            self.pages.resize_with(other.pages.len(), || None);
        }
        for (target, source) in self.pages.iter_mut().zip(&other.pages) {
            if let Some(source) = source {
                if let Some(target) = target {
                    for (a, b) in target.iter_mut().zip(source.iter()) {
                        *a += b;
                    }
                } else {
                    *target = Some(source.clone());
                }
            }
        }
        self.moments.merge(&other.moments);
    }

    fn into_snapshot(self) -> HistogramSnapshot {
        self.snapshot()
    }
}

pub(crate) fn quantile(
    values: impl Iterator<Item = (f64, u64)>,
    count: u64,
    min: i64,
    max: i64,
    q: f64,
) -> Option<f64> {
    let mut remaining = rank(count, q)?;
    if remaining == 1 {
        return Some(min as f64);
    }
    if remaining == count {
        return Some(max as f64);
    }
    for (value, weight) in values {
        if remaining <= weight {
            return Some(value);
        }
        remaining -= weight;
    }
    None
}

/// Low-overhead latency histogram. Defaults to three significant digits
/// (at most 0.1% relative error) and the inclusive range 1..=3_600_000_000_000.
/// Updates outside the range are clamped **before** computing all statistics.
pub struct HdrHistogram(Mutex<Hdr>);

impl Default for HdrHistogram {
    fn default() -> Self {
        Self::new(3).expect("valid default HDR layout")
    }
}

impl HdrHistogram {
    pub fn new(significant_digits: u8) -> Result<Self> {
        Self::with_bounds(1, DEFAULT_MAX, significant_digits)
    }

    /// Requires 0 <= min < max and 1..=5 significant digits.
    pub fn with_bounds(min: i64, max: i64, significant_digits: u8) -> Result<Self> {
        let layout = Layout::new(min, max, significant_digits)?;
        Ok(Self(Mutex::new(Hdr::new(layout))))
    }

    /// Add another histogram with the same range and precision, leaving the
    /// source unchanged. Never hold both locks, including on a self-merge.
    pub fn merge(&self, other: &Self) -> Result<()> {
        let source = other.0.lock().clone();
        self.0.lock().try_merge(&source)
    }

    pub fn reset(&self) {
        let mut state = self.0.lock();
        *state = Hdr::new(state.layout);
    }
}

impl Histogram for HdrHistogram {
    fn update(&self, value: i64) {
        self.0.lock().update(value);
    }

    fn count(&self) -> u64 {
        self.0.lock().moments.count
    }

    fn quantile(&self, q: f64) -> Option<f64> {
        let state = self.0.lock();
        let moments = state.moments;
        let values = state.values();
        quantile(values, moments.count, moments.min, moments.max, q)
    }
}

impl HistogramWithStatistics for HdrHistogram {
    fn snapshot(&self) -> HistogramSnapshot {
        self.0.lock().snapshot()
    }

    fn statistics(&self) -> HistogramStatistics {
        self.0.lock().moments.statistics()
    }
}

/// A rolling HDR histogram. Buckets expire as a unit on both reads and writes.
/// A value may expire up to one bucket width before the full window elapses.
pub struct SlidingWindowHdrHistogram(Window<Hdr>);

impl SlidingWindowHdrHistogram {
    pub fn new(window: Duration, buckets: usize) -> Result<Self> {
        Self::with_bounds(window, buckets, 1, DEFAULT_MAX, 3)
    }

    pub fn with_bounds(
        window: Duration,
        buckets: usize,
        min: i64,
        max: i64,
        digits: u8,
    ) -> Result<Self> {
        Self::with_bounds_and_clock(window, buckets, min, max, digits, elapsed)
    }

    /// Use a monotonic clock returning the time since a fixed origin.
    pub fn with_clock(
        window: Duration,
        buckets: usize,
        clock: impl Fn() -> Duration + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::with_bounds_and_clock(window, buckets, 1, DEFAULT_MAX, 3, clock)
    }

    /// Configure both the HDR layout and the monotonic clock.
    pub fn with_bounds_and_clock(
        window: Duration,
        buckets: usize,
        min: i64,
        max: i64,
        digits: u8,
        clock: impl Fn() -> Duration + Send + Sync + 'static,
    ) -> Result<Self> {
        let hdr = Hdr::new(Layout::new(min, max, digits)?);
        Ok(Self(Window::new(window, buckets, hdr, clock)?))
    }

    /// Merge corresponding live buckets. Both clocks must use the same origin.
    pub fn merge(&self, other: &Self) -> Result<()> {
        self.0.merge(&other.0)
    }

    pub fn reset(&self) {
        self.0.reset();
    }
}

impl Histogram for SlidingWindowHdrHistogram {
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

impl HistogramWithStatistics for SlidingWindowHdrHistogram {
    fn snapshot(&self) -> HistogramSnapshot {
        self.0.snapshot()
    }

    fn statistics(&self) -> HistogramStatistics {
        self.0.moments().statistics()
    }
}

//! Shared time buckets for the two mergeable histograms.

use crate::{histogram::Moments, HistogramSnapshot};
use parking_lot::{Mutex, MutexGuard};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeMap,
    sync::OnceLock,
    time::{Duration, Instant},
};

pub(crate) trait Bucket: Clone {
    fn update(&mut self, value: i64);
    fn moments(&self) -> Moments;
    fn compatible(&self, other: &Self) -> bool;
    fn merge(&mut self, other: &Self);
    fn into_snapshot(self) -> HistogramSnapshot;

    fn try_merge(&mut self, source: &Self) -> Result<()> {
        if !self.compatible(source) {
            return Err(incompatible());
        }
        check_count(self.moments().count, source.moments().count)?;
        self.merge(source);
        Ok(())
    }
}

fn incompatible() -> RhError {
    RhError::new(ErrorCode::Config, "incompatible histogram configurations")
}

fn check_count(left: u64, right: u64) -> Result<()> {
    left.checked_add(right)
        .ok_or_else(|| RhError::new(ErrorCode::State, "histogram count overflow"))?;
    Ok(())
}

pub(crate) fn elapsed() -> Duration {
    // A shared origin makes independently constructed windows mergeable.
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed()
}

struct State<B> {
    tick: u128,
    // Sparse, time-ordered slots. An idle window never allocates empty buckets
    // or walks the intervening ticks after a large clock jump.
    slots: BTreeMap<u128, B>,
}

pub(crate) struct Window<B> {
    window_ns: u128,
    buckets: u128,
    clock: Box<dyn Fn() -> Duration + Send + Sync>,
    empty: B,
    state: Mutex<State<B>>,
}

impl<B: Bucket> Window<B> {
    pub fn new(
        window: Duration,
        buckets: usize,
        empty: B,
        clock: impl Fn() -> Duration + Send + Sync + 'static,
    ) -> Result<Self> {
        let window_ns = window.as_nanos();
        if buckets == 0 || buckets as u128 > window_ns || buckets > u32::MAX as usize {
            return Err(RhError::new(
                ErrorCode::Config,
                "a histogram window needs 1..=u32::MAX buckets of at least one nanosecond each",
            ));
        }
        Ok(Self {
            window_ns,
            buckets: buckets as u128,
            clock: Box::new(clock),
            empty,
            state: Mutex::new(State {
                tick: 0,
                slots: BTreeMap::new(),
            }),
        })
    }

    fn live(&self) -> MutexGuard<'_, State<B>> {
        // Multiply before dividing to avoid rounding the window when its
        // duration isn't divisible by the bucket count. Even Duration::MAX
        // times u32::MAX fits u128. Call user code outside the lock.
        let now = (self.clock)().as_nanos() * self.buckets / self.window_ns;
        let mut state = self.state.lock();
        if now > state.tick {
            state.tick = now;
            while state
                .slots
                .first_key_value()
                .is_some_and(|(&t, _)| t + self.buckets <= now)
            {
                state.slots.pop_first();
            }
        }
        state
    }

    pub fn update(&self, value: i64) {
        let mut state = self.live();
        let tick = state.tick;
        state
            .slots
            .entry(tick)
            .or_insert_with(|| self.empty.clone())
            .update(value);
    }

    pub fn moments(&self) -> Moments {
        let state = self.live();
        let mut moments = Moments::default();
        for bucket in state.slots.values() {
            moments.merge(&bucket.moments());
        }
        moments
    }

    pub fn snapshot(&self) -> HistogramSnapshot {
        let mut combined = self.empty.clone();
        for bucket in self.live().slots.values() {
            combined.merge(bucket);
        }
        combined.into_snapshot()
    }

    pub fn reset(&self) {
        self.state.lock().slots.clear();
    }

    pub fn merge(&self, other: &Self) -> Result<()> {
        if self.window_ns != other.window_ns
            || self.buckets != other.buckets
            || !self.empty.compatible(&other.empty)
        {
            return Err(incompatible());
        }

        let mut source = other.live().slots.clone();
        let mut state = self.live();
        // A tick may have elapsed between the two reads. Never rejuvenate old
        // samples by putting the entire source into the current bucket.
        source.retain(|&t, _| t <= state.tick && t + self.buckets > state.tick);
        let count = |slots: &BTreeMap<u128, B>| slots.values().map(|b| b.moments().count).sum();
        check_count(count(&state.slots), count(&source))?;
        for (tick, bucket) in source {
            state
                .slots
                .entry(tick)
                .and_modify(|b| b.merge(&bucket))
                .or_insert(bucket);
        }
        Ok(())
    }
}

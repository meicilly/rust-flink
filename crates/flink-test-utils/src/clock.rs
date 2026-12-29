//! Clocks with a common nanosecond time base.
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const NANOS_PER_MILLI: u64 = 1_000_000;

fn nanos(duration: Duration) -> u64 {
    duration.as_nanos().try_into().unwrap_or(u64::MAX)
}

pub trait TestClock: Send + Sync {
    fn now_nanos(&self) -> u64;

    fn now_millis(&self) -> u64 {
        self.now_nanos() / NANOS_PER_MILLI
    }

    /// Time since a previous reading of `now_nanos` on this clock.
    fn elapsed_since(&self, start_nanos: u64) -> Duration {
        Duration::from_nanos(self.now_nanos().saturating_sub(start_nanos))
    }
}

/// Clones share one monotonic timeline. The default clock starts at zero.
#[derive(Debug, Clone, Default)]
pub struct ManualClock {
    nanos: Arc<AtomicU64>,
}

impl ManualClock {
    pub fn new(initial_millis: u64) -> Self {
        Self {
            nanos: Arc::new(AtomicU64::new(
                initial_millis.saturating_mul(NANOS_PER_MILLI),
            )),
        }
    }

    /// Advance atomically, saturating at the last representable nanosecond.
    pub fn advance(&self, delta: Duration) {
        let delta = nanos(delta);
        self.nanos
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |now| {
                Some(now.saturating_add(delta))
            })
            .expect("the update always returns Some");
    }

    /// Move forward to the given millisecond, ignoring requests to rewind.
    pub fn set_millis(&self, millis: u64) {
        self.nanos
            .fetch_max(millis.saturating_mul(NANOS_PER_MILLI), Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> u64 {
        self.now_nanos()
    }
}

impl TestClock for ManualClock {
    fn now_nanos(&self) -> u64 {
        self.nanos.load(Ordering::Relaxed)
    }
}

/// Wall-clock time since the Unix epoch.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl TestClock for SystemClock {
    fn now_nanos(&self) -> u64 {
        nanos(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn snapshots_preserve_submillisecond_precision() {
        let clock = ManualClock::new(17);
        let start = clock.snapshot();
        assert_eq!(start, 17_000_000);
        clock.advance(Duration::from_nanos(456));
        clock.set_millis(17);
        assert_eq!(clock.now_millis(), 17);
        assert_eq!(clock.elapsed_since(start), Duration::from_nanos(456));
        clock.set_millis(21);
        clock.set_millis(19);
        assert_eq!(clock.elapsed_since(start), Duration::from_millis(4));
        assert_eq!(clock.elapsed_since(u64::MAX), Duration::ZERO);
    }

    #[test]
    fn concurrent_advances_never_rewind_or_lose_updates() {
        let clock = ManualClock::default();
        thread::scope(|scope| {
            for _ in 0..8 {
                let clock = clock.clone();
                scope.spawn(move || {
                    for _ in 0..1_000 {
                        let before = clock.snapshot();
                        clock.advance(Duration::from_nanos(1));
                        clock.set_millis(0);
                        assert!(clock.now_nanos() > before);
                    }
                });
            }
        });
        assert_eq!(clock.now_nanos(), 8_000);
    }

    #[test]
    fn overflow_saturates_instead_of_wrapping() {
        let clock = ManualClock::new(1);
        clock.advance(Duration::MAX);
        clock.advance(Duration::from_nanos(1));
        assert_eq!(clock.snapshot(), u64::MAX);
        assert_eq!(ManualClock::new(u64::MAX).snapshot(), u64::MAX);
    }

    #[test]
    fn system_clock_uses_the_unix_epoch() {
        let clock: &dyn TestClock = &SystemClock;
        let before = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let millis = clock.now_millis();
        let after = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        assert!((before.as_millis()..=after.as_millis()).contains(&u128::from(millis)));
    }
}

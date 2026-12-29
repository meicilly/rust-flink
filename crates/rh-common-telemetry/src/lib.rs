use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
};
use tracing_subscriber::EnvFilter;

pub fn init_logging(default_filter: &str) -> Result<()> {
    let filter =
        EnvFilter::try_new(std::env::var("RUST_LOG").unwrap_or_else(|_| default_filter.into()))
            .map_err(|e| RhError::new(ErrorCode::Config, e.to_string()))?;
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .try_init()
        .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))
}

pub trait Counter: Send + Sync {
    fn inc(&self, delta: i64);
    fn dec(&self, delta: i64) {
        self.inc(delta.wrapping_neg());
    }
    fn count(&self) -> i64;
}

impl Counter for AtomicI64 {
    fn inc(&self, delta: i64) {
        self.fetch_add(delta, Ordering::Relaxed);
    }
    fn count(&self) -> i64 {
        self.load(Ordering::Relaxed)
    }
}

pub trait Gauge<T = f64>: Send + Sync {
    fn value(&self) -> T;
}

impl<T, F: Fn() -> T + Send + Sync> Gauge<T> for F {
    fn value(&self) -> T {
        self()
    }
}

pub trait Histogram: Send + Sync {
    fn update(&self, value: i64);
    fn count(&self) -> u64;
    fn quantile(&self, q: f64) -> Option<f64>;
}

pub enum Metric {
    Counter(Arc<dyn Counter>),
    Gauge(Arc<dyn Gauge>),
    Histogram(Arc<dyn Histogram>),
}

pub trait MetricRegistry: Send + Sync {
    fn register(&self, scope: &[&str], name: &str, metric: Metric) -> Result<()>;
    fn unregister(&self, scope: &[&str], name: &str);
}

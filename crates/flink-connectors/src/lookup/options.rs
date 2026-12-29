use crate::common::invalid;
use flink_table_common::ConfigOption;
use rh_common_error::Result;
use std::{collections::BTreeMap, str::FromStr, time::Duration};
use tokio::sync::Semaphore;

const MAX_ROWS: &str = "lookup.cache.max-rows";
const TTL: &str = "lookup.cache.ttl";
const MISSING: &str = "lookup.cache.caching-missing-key";
const RETRIES: &str = "lookup.max-retries";
const DELAY: &str = "lookup.retry.delay";
const TIMEOUT: &str = "lookup.timeout";
const ASYNC: &str = "lookup.async";
const CONCURRENCY: &str = "lookup.max-concurrent-requests";
const KEYS: [&str; 8] = [
    MAX_ROWS,
    TTL,
    MISSING,
    RETRIES,
    DELAY,
    TIMEOUT,
    ASYNC,
    CONCURRENCY,
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupCacheConfig {
    /// Maximum number of keys, including cached misses.
    pub max_rows: usize,
    /// Time since insertion. A hit changes recency but never extends the TTL.
    pub ttl: Duration,
    pub cache_missing_keys: bool,
}

impl Default for LookupCacheConfig {
    fn default() -> Self {
        Self {
            max_rows: 10_000,
            ttl: Duration::from_secs(300),
            cache_missing_keys: true,
        }
    }
}

impl LookupCacheConfig {
    pub(super) fn validate(&self) -> Result<()> {
        if self.max_rows == 0 {
            return Err(invalid(format!("{MAX_ROWS} must be positive")));
        }
        if self.ttl.is_zero() {
            return Err(invalid(format!("{TTL} must be positive")));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupRetryStrategy {
    /// Additional attempts after the first failure.
    pub max_retries: usize,
    pub retry_delay: Duration,
    /// Per attempt, excluding time waiting for a concurrency permit.
    pub timeout: Duration,
}

impl Default for LookupRetryStrategy {
    fn default() -> Self {
        Self {
            max_retries: 3,
            retry_delay: Duration::from_millis(100),
            timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupOptions {
    pub cache: Option<LookupCacheConfig>,
    pub retry: LookupRetryStrategy,
    pub max_concurrent_requests: usize,
    pub async_enabled: bool,
}

impl Default for LookupOptions {
    fn default() -> Self {
        Self {
            cache: None,
            retry: LookupRetryStrategy::default(),
            max_concurrent_requests: 32,
            async_enabled: true,
        }
    }
}

fn parse<T: FromStr>(options: &BTreeMap<String, String>, key: &str, default: T) -> Result<T> {
    options.get(key).map_or(Ok(default), |s| {
        s.trim()
            .parse()
            .map_err(|_| invalid(format!("invalid {key}: {s}")))
    })
}

fn duration(options: &BTreeMap<String, String>, key: &str, default: Duration) -> Result<Duration> {
    let Some(value) = options.get(key) else {
        return Ok(default);
    };
    let s = value.trim();
    let (number, scale) = if let Some(n) = s.strip_suffix("ms") {
        (n, 1)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1_000)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60_000)
    } else {
        (s, 1)
    };
    number
        .trim()
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(scale))
        .map(Duration::from_millis)
        .ok_or_else(|| invalid(format!("invalid {key}: {value}")))
}

impl LookupOptions {
    pub fn config_options() -> Vec<ConfigOption> {
        KEYS.into_iter().map(ConfigOption::new).collect()
    }

    /// Caching is opt-in. Setting any cache option enables it with defaults
    /// for the omitted fields. Bare duration values are milliseconds.
    pub fn from_options(options: &BTreeMap<String, String>) -> Result<Self> {
        if let Some(key) = options
            .keys()
            .find(|k| k.starts_with("lookup.") && !KEYS.contains(&k.as_str()))
        {
            return Err(invalid(format!("unknown lookup option {key}")));
        }
        let mut result = Self::default();
        if [MAX_ROWS, TTL, MISSING]
            .iter()
            .any(|k| options.contains_key(*k))
        {
            let defaults = LookupCacheConfig::default();
            let cache = LookupCacheConfig {
                max_rows: parse(options, MAX_ROWS, defaults.max_rows)?,
                ttl: duration(options, TTL, defaults.ttl)?,
                cache_missing_keys: parse(options, MISSING, defaults.cache_missing_keys)?,
            };
            cache.validate()?;
            result.cache = Some(cache);
        }
        result.retry.max_retries = parse(options, RETRIES, result.retry.max_retries)?;
        result.retry.retry_delay = duration(options, DELAY, result.retry.retry_delay)?;
        result.retry.timeout = duration(options, TIMEOUT, result.retry.timeout)?;
        result.max_concurrent_requests =
            parse(options, CONCURRENCY, result.max_concurrent_requests)?;
        result.async_enabled = parse(options, ASYNC, result.async_enabled)?;
        result.validate_requests()?;
        Ok(result)
    }

    pub(super) fn validate_requests(&self) -> Result<()> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&self.max_concurrent_requests) {
            return Err(invalid(format!("invalid {CONCURRENCY}")));
        }
        if self.retry.timeout.is_zero() {
            return Err(invalid(format!("{TIMEOUT} must be positive")));
        }
        Ok(())
    }
}

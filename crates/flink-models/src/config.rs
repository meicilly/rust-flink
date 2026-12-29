//! Batch, cache, deadline and retry settings for one inference runner.

use crate::{invalid, ErrorCode, Result, RhError};
use rh_common_config::Configuration;
use std::time::{Duration, Instant};

/// How to select a live entry when inserting into a full cache.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CachePolicy {
    /// Evict the least recently used entry. Hits update recency.
    #[default]
    Lru,
    /// Evict the earliest insertion. Hits do not change the order.
    Fifo,
}

/// A bounded, per-model prediction cache. Only enable it for deterministic models.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheConfig {
    /// Maximum number of distinct cached inputs, strictly positive.
    pub capacity: usize,
    /// Time since insertion after which a prediction expires. Hits never extend it.
    pub ttl: Option<Duration>,
    /// Capacity eviction order.
    pub policy: CachePolicy,
}

impl CacheConfig {
    /// Configure an LRU cache without time-based expiration.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            ttl: None,
            policy: CachePolicy::Lru,
        }
    }
}

/// Fixed-delay retries per provider invocation. A retry repeats the entire
/// failed chunk, so providers should tolerate repeated requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Additional attempts after the initial call. Zero disables retries.
    pub max_retries: usize,
    /// Delay between a retryable failure and the next attempt.
    pub backoff: Duration,
    /// Provider error categories eligible for retry. Deadlines use Network.
    pub retryable_codes: Vec<ErrorCode>,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 0,
            backoff: Duration::ZERO,
            retryable_codes: vec![
                ErrorCode::Network,
                ErrorCode::Rpc,
                ErrorCode::Io,
                ErrorCode::Backpressure,
            ],
        }
    }
}

impl RetryPolicy {
    /// Configure retries for transient network, RPC, I/O and backpressure errors.
    pub fn new(max_retries: usize, backoff: Duration) -> Self {
        Self {
            max_retries,
            backoff,
            ..Self::default()
        }
    }

    /// Classify a provider error independently of the remaining attempt budget.
    /// Runner validation errors are never sent to this classifier.
    pub fn is_retryable(&self, error: &RhError) -> bool {
        self.retryable_codes.contains(&error.code())
    }
}

/// Execution policy. Defaults to batches of 32, one batch at a time, with
/// caching, deadlines and retries disabled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InferenceConfig {
    /// Maximum number of uncached inputs in one provider batch.
    pub batch_size: usize,
    /// Maximum concurrent chunks of one asynchronous request. Sync calls are serial.
    pub max_in_flight: usize,
    /// Optional prediction cache, private to this runner.
    pub cache: Option<CacheConfig>,
    /// Deadline for each provider attempt, excluding retry backoff.
    pub timeout: Option<Duration>,
    /// Per-chunk retry budget and error classification.
    pub retry: RetryPolicy,
}

impl Default for InferenceConfig {
    fn default() -> Self {
        Self {
            batch_size: 32,
            max_in_flight: 1,
            cache: None,
            timeout: None,
            retry: RetryPolicy::default(),
        }
    }
}

impl InferenceConfig {
    /// Read optional `model.inference.*` settings from the workspace configuration.
    ///
    /// The suffixes are `batch-size`, `max-in-flight`, `timeout-ms`,
    /// `retry.max-retries`, `retry.backoff-ms`, `cache.capacity`, `cache.ttl-ms`
    /// and `cache.policy` (`lru` or `fifo`). Specifying capacity enables the cache.
    pub fn from_configuration(config: &Configuration) -> Result<Self> {
        let mut result = Self::default();
        if let Some(size) = config.get_usize("model.inference.batch-size")? {
            result.batch_size = size;
        }
        if let Some(limit) = config.get_usize("model.inference.max-in-flight")? {
            result.max_in_flight = limit;
        }
        result.timeout = config
            .get_u64("model.inference.timeout-ms")?
            .map(Duration::from_millis);
        result.retry = RetryPolicy::new(
            config
                .get_usize("model.inference.retry.max-retries")?
                .unwrap_or_default(),
            Duration::from_millis(
                config
                    .get_u64("model.inference.retry.backoff-ms")?
                    .unwrap_or_default(),
            ),
        );
        let ttl = config
            .get_u64("model.inference.cache.ttl-ms")?
            .map(Duration::from_millis);
        let policy = config.get_string("model.inference.cache.policy");
        if let Some(capacity) = config.get_usize("model.inference.cache.capacity")? {
            let policy = match policy.unwrap_or("lru").to_ascii_lowercase().as_str() {
                "lru" => CachePolicy::Lru,
                "fifo" => CachePolicy::Fifo,
                other => return Err(invalid(format!("unknown model cache policy '{other}'"))),
            };
            result.cache = Some(CacheConfig {
                capacity,
                ttl,
                policy,
            });
        } else if ttl.is_some() || policy.is_some() {
            return Err(invalid(
                "cache settings require model.inference.cache.capacity",
            ));
        }
        result.validate()?;
        Ok(result)
    }

    /// Reject unusable sizes, zero deadlines or TTLs, and overflowing timers.
    pub fn validate(&self) -> Result<()> {
        if self.batch_size == 0 || self.max_in_flight == 0 {
            return Err(invalid("batch size and max in flight must be positive"));
        }
        if let Some(cache) = self.cache {
            if cache.capacity == 0 || cache.ttl == Some(Duration::ZERO) {
                return Err(invalid("model cache capacity and TTL must be positive"));
            }
        }
        let now = Instant::now();
        if self
            .timeout
            .is_some_and(|d| d.is_zero() || now.checked_add(d).is_none())
        {
            return Err(invalid("invalid model inference timeout"));
        }
        if now.checked_add(self.retry.backoff).is_none() {
            return Err(invalid("model retry backoff overflow"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_dotted_workspace_settings_and_defaults() -> Result<()> {
        assert_eq!(
            InferenceConfig::from_configuration(&Configuration::new())?,
            InferenceConfig::default()
        );
        let config = Configuration::from_toml(
            r#"
            [model.inference]
            batch-size = 6
            max-in-flight = 2
            timeout-ms = 500
            cache.capacity = 32
            cache.ttl-ms = 1000
            cache.policy = "FIFO"
            retry.max-retries = 3
            retry.backoff-ms = 10
        "#,
        )?;
        let parsed = InferenceConfig::from_configuration(&config)?;
        assert_eq!(parsed.batch_size, 6);
        assert_eq!(parsed.max_in_flight, 2);
        assert_eq!(parsed.timeout, Some(Duration::from_millis(500)));
        assert_eq!(parsed.retry, RetryPolicy::new(3, Duration::from_millis(10)));
        assert_eq!(
            parsed.cache,
            Some(CacheConfig {
                capacity: 32,
                policy: CachePolicy::Fifo,
                ttl: Some(Duration::from_secs(1))
            })
        );
        Ok(())
    }

    #[test]
    fn invalid_settings_fail_before_prediction() {
        for (suffix, value) in [
            ("batch-size", "0"),
            ("max-in-flight", "0"),
            ("timeout-ms", "0"),
            ("cache.capacity", "0"),
            ("cache.ttl-ms", "0"),
            ("cache.policy", "random"),
            ("retry.max-retries", "-1"),
            ("retry.backoff-ms", "oops"),
        ] {
            let mut config = Configuration::new();
            config.set("model.inference.cache.capacity", 2);
            config.set(format!("model.inference.{suffix}"), value);
            let error = InferenceConfig::from_configuration(&config).unwrap_err();
            assert_eq!(error.code(), ErrorCode::Config);
        }
        let mut missing_capacity = Configuration::new();
        missing_capacity.set("model.inference.cache.ttl-ms", 10);
        assert!(InferenceConfig::from_configuration(&missing_capacity).is_err());
        assert!(InferenceConfig {
            timeout: Some(Duration::MAX),
            ..InferenceConfig::default()
        }
        .validate()
        .is_err());
    }

    #[test]
    fn retry_categories_are_configurable_and_separate_from_the_budget() {
        let mut policy = RetryPolicy::default();
        let network = RhError::new(ErrorCode::Network, "offline");
        let state = RhError::new(ErrorCode::State, "not loaded");
        assert_eq!(policy.max_retries, 0);
        assert!(policy.is_retryable(&network));
        assert!(!policy.is_retryable(&state));
        policy.retryable_codes = vec![ErrorCode::State];
        assert!(!policy.is_retryable(&network));
        assert!(policy.is_retryable(&state));
    }
}

//! Typed LOOKUP hint options. Durations are normalized once, during parsing.

use crate::invalid;
use rh_common_error::Result;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LookupMode {
    #[default]
    Sync,
    Async,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum LookupCache {
    #[default]
    None,
    Partial {
        max_rows: u64,
        ttl_ms: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixedDelayRetry {
    pub delay_ms: u64,
    pub max_attempts: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LookupRetry {
    /// Without an explicit strategy, the connector supplies the retry schedule.
    LookupMiss { strategy: Option<FixedDelayRetry> },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LookupConfig {
    pub mode: LookupMode,
    pub cache: LookupCache,
    pub retry: Option<LookupRetry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupHint {
    pub table: String,
    pub config: LookupConfig,
}

fn positive(key: &str, value: &str) -> Result<u64> {
    value
        .parse()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| invalid(format!("LOOKUP '{key}' must be a positive integer")))
}

fn duration_ms(key: &str, value: &str) -> Result<u64> {
    let value = value.trim();
    let split = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let (amount, unit) = value.split_at(split);
    let multiplier = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "ms" | "millisecond" | "milliseconds" => 1,
        "s" | "sec" | "second" | "seconds" => 1_000,
        "m" | "min" | "minute" | "minutes" => 60_000,
        "h" | "hour" | "hours" => 3_600_000,
        "d" | "day" | "days" => 86_400_000,
        _ => return Err(invalid(format!("invalid LOOKUP '{key}' duration: {value}"))),
    };
    positive(key, amount)?
        .checked_mul(multiplier)
        .ok_or_else(|| invalid(format!("LOOKUP '{key}' duration overflows milliseconds")))
}

impl LookupHint {
    pub(crate) fn from_options(mut options: BTreeMap<String, String>) -> Result<Self> {
        let table = options
            .remove("table")
            .filter(|name| !name.trim().is_empty())
            .ok_or_else(|| invalid("LOOKUP requires a nonempty 'table'"))?;
        let mode = match options.remove("async").as_deref() {
            None => LookupMode::Sync,
            Some(s) if s.eq_ignore_ascii_case("false") => LookupMode::Sync,
            Some(s) if s.eq_ignore_ascii_case("true") => LookupMode::Async,
            _ => return Err(invalid("LOOKUP 'async' must be true or false")),
        };
        let cache = match options
            .remove("cache")
            .unwrap_or_else(|| "NONE".into())
            .to_ascii_uppercase()
            .as_str()
        {
            "NONE" => {
                if options.contains_key("max-rows") || options.contains_key("ttl") {
                    return Err(invalid("LOOKUP 'max-rows' and 'ttl' require cache=PARTIAL"));
                }
                LookupCache::None
            }
            "PARTIAL" => {
                let (Some(rows), Some(ttl)) = (options.remove("max-rows"), options.remove("ttl"))
                else {
                    return Err(invalid(
                        "LOOKUP cache=PARTIAL requires 'max-rows' and 'ttl'",
                    ));
                };
                LookupCache::Partial {
                    max_rows: positive("max-rows", &rows)?,
                    ttl_ms: duration_ms("ttl", &ttl)?,
                }
            }
            _ => return Err(invalid("LOOKUP 'cache' must be PARTIAL or NONE")),
        };
        let strategy =
            match (
                options.remove("retry-strategy"),
                options.remove("fixed-delay"),
                options.remove("max-attempts"),
            ) {
                (None, None, None) => None,
                (Some(name), Some(delay), Some(attempts))
                    if name.replace('_', "-").eq_ignore_ascii_case("fixed-delay") =>
                {
                    Some(FixedDelayRetry {
                        delay_ms: duration_ms("fixed-delay", &delay)?,
                        max_attempts: positive("max-attempts", &attempts)?
                            .try_into()
                            .map_err(|_| invalid("LOOKUP 'max-attempts' out of range"))?,
                    })
                }
                _ => return Err(invalid(
                    "LOOKUP retry-strategy=fixed-delay requires 'fixed-delay' and 'max-attempts'",
                )),
            };
        let retry = match options.remove("retry-predicate") {
            None if strategy.is_none() => None,
            Some(s) if s.replace('_', "-").eq_ignore_ascii_case("lookup-miss") => {
                Some(LookupRetry::LookupMiss { strategy })
            }
            _ => return Err(invalid("LOOKUP 'retry-predicate' must be lookup-miss")),
        };
        if let Some(key) = options.keys().next() {
            return Err(invalid(format!("unknown LOOKUP option '{key}'")));
        }
        Ok(Self {
            table,
            config: LookupConfig { mode, cache, retry },
        })
    }
}

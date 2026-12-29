//! Flink 2.0.0 `ForStConfigurableOptions` and checkpoint settings.
//!
//! The embedded engine materializes state in memory. Its segment format
//! has no native block tables, Bloom filters or LSM levels.

use crate::ForStTuning;
use rh_common_error::{ErrorCode, Result, RhError};
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ForStCompactionStyle {
    #[default]
    Level,
    Universal,
    Fifo,
}

/// Flink defaults apply only when explicitly selecting this factory.
/// All sizes are bytes. Block table, Bloom and multi-level compaction
/// settings are validated for compatibility. The local engine uses its
/// existing sorted-run merger for all three compaction styles.
/// Disk cache limits are reserved for remote primary storage.
/// The original `ForStOptions` and `ForStTuning` keep their defaults.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ForStConfigurableOptions {
    pub write_buffer_size: u64,
    pub max_write_buffer_number: usize,
    pub min_write_buffer_number_to_merge: usize,
    pub block_cache_size: u64,
    pub block_size: u64,
    pub metadata_block_size: u64,
    pub use_bloom_filter: bool,
    pub bloom_filter_bits_per_key: f64,
    pub compaction_style: ForStCompactionStyle,
    pub max_background_threads: usize,
    /// -1 means unlimited.
    pub max_open_files: i32,
    pub target_file_size_base: u64,
    pub max_size_level_base: u64,
    /// Zero disables the corresponding disk cache constraint.
    pub cache_size_based_limit: u64,
    pub cache_reserve_size: u64,
    /// Byte threshold, independent of the local executor's request count.
    /// Zero disables this threshold.
    pub write_batch_size: u64,
    pub executor_read_io_parallelism: usize,
    pub executor_write_io_parallelism: usize,
    pub executor_coordinator_inline: bool,
    pub incremental_checkpoints: bool,
}

const PREFIX: &str = "state.backend.forst.";
const MIB: u64 = 1024 * 1024;

impl Default for ForStConfigurableOptions {
    fn default() -> Self {
        Self {
            write_buffer_size: 64 * MIB,
            max_write_buffer_number: 2,
            min_write_buffer_number_to_merge: 1,
            block_cache_size: 8 * MIB,
            block_size: 4096,
            metadata_block_size: 4096,
            use_bloom_filter: false,
            bloom_filter_bits_per_key: 10.0,
            compaction_style: ForStCompactionStyle::Level,
            max_background_threads: 2,
            max_open_files: -1,
            target_file_size_base: 64 * MIB,
            max_size_level_base: 256 * MIB,
            cache_size_based_limit: 0,
            cache_reserve_size: 256 * MIB,
            write_batch_size: 2 * MIB,
            executor_read_io_parallelism: 3,
            executor_write_io_parallelism: 1,
            executor_coordinator_inline: false,
            incremental_checkpoints: false,
        }
    }
}

fn invalid(key: &str, reason: &str) -> RhError {
    let prefix = if key.starts_with("state.backend.") || key.starts_with("execution.") {
        ""
    } else {
        PREFIX
    };
    RhError::new(ErrorCode::Config, format!("{prefix}{key} {reason}"))
}

fn parse<T: FromStr>(key: &str, value: &str) -> Result<T> {
    value
        .parse()
        .map_err(|_| invalid(key, &format!("has invalid value {value:?}")))
}

fn flag(key: &str, value: &str) -> Result<bool> {
    if value.eq_ignore_ascii_case("true") {
        Ok(true)
    } else if value.eq_ignore_ascii_case("false") {
        Ok(false)
    } else {
        Err(invalid(key, "must be true or false"))
    }
}

// Flink MemorySize accepts an integral magnitude, optional whitespace and
// binary units. Bound the result to Java's signed long even on 64-bit hosts.
fn bytes(key: &str, value: &str) -> Result<u64> {
    let end = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    if end == 0 {
        return Err(invalid(key, "requires a non-negative integer size"));
    }
    let unit = match value[end..].trim_start().to_ascii_lowercase().as_str() {
        "" | "b" | "bytes" => 1,
        "k" | "kb" | "kib" | "kibibytes" => 1024,
        "m" | "mb" | "mib" | "mebibytes" => MIB,
        "g" | "gb" | "gib" | "gibibytes" => 1024 * MIB,
        "t" | "tb" | "tib" | "tebibytes" => MIB * MIB,
        _ => return Err(invalid(key, "has an invalid memory unit")),
    };
    parse::<u64>(key, &value[..end])?
        .checked_mul(unit)
        .filter(|n| *n <= i64::MAX as u64)
        .ok_or_else(|| invalid(key, "exceeds the Flink MemorySize range"))
}

impl ForStConfigurableOptions {
    /// Read a string map (borrowed or owned). Unrelated settings are ignored.
    /// The canonical checkpoint key wins over its deprecated alias in any order.
    pub fn from_config<K: AsRef<str>, V: AsRef<str>>(
        config: impl IntoIterator<Item = (K, V)>,
    ) -> Result<Self> {
        let mut options = Self::default();
        let mut incremental = None;
        let mut legacy = None;
        for (key, raw) in config {
            let key = key.as_ref();
            match key {
                "execution.checkpointing.incremental" => {
                    incremental = Some(("execution.checkpointing.incremental", raw));
                    continue;
                }
                "state.backend.incremental" => {
                    legacy = Some(("state.backend.incremental", raw));
                    continue;
                }
                _ => {}
            }
            let Some(suffix) = key.strip_prefix(PREFIX) else {
                continue;
            };
            let value = raw.as_ref().trim();
            match suffix {
                "writebuffer.size" => options.write_buffer_size = bytes(key, value)?,
                "writebuffer.count" => options.max_write_buffer_number = parse(key, value)?,
                "writebuffer.number-to-merge" => {
                    options.min_write_buffer_number_to_merge = parse(key, value)?
                }
                "block.cache-size" => options.block_cache_size = bytes(key, value)?,
                "block.blocksize" => options.block_size = bytes(key, value)?,
                "block.metadata-blocksize" => options.metadata_block_size = bytes(key, value)?,
                "use-bloom-filter" => options.use_bloom_filter = flag(key, value)?,
                "bloom-filter.bits-per-key" => {
                    options.bloom_filter_bits_per_key = parse(key, value)?
                }
                "compaction.style" => {
                    options.compaction_style = match value.to_ascii_uppercase().as_str() {
                        "LEVEL" => ForStCompactionStyle::Level,
                        "UNIVERSAL" => ForStCompactionStyle::Universal,
                        "FIFO" => ForStCompactionStyle::Fifo,
                        _ => return Err(invalid(key, "must be LEVEL, UNIVERSAL or FIFO")),
                    }
                }
                "thread.num" => options.max_background_threads = parse(key, value)?,
                "files.open" => options.max_open_files = parse(key, value)?,
                "compaction.level.target-file-size-base" => {
                    options.target_file_size_base = bytes(key, value)?
                }
                "compaction.level.max-size-level-base" => {
                    options.max_size_level_base = bytes(key, value)?
                }
                "cache.size-based-limit" => options.cache_size_based_limit = bytes(key, value)?,
                "cache.reserve-size" => options.cache_reserve_size = bytes(key, value)?,
                "write-batch-size" => options.write_batch_size = bytes(key, value)?,
                "executor.read-io-parallelism" => {
                    options.executor_read_io_parallelism = parse(key, value)?
                }
                "executor.write-io-parallelism" => {
                    options.executor_write_io_parallelism = parse(key, value)?
                }
                "executor.inline-coordinator" => {
                    options.executor_coordinator_inline = flag(key, value)?
                }
                _ => {}
            }
        }
        if let Some((key, value)) = incremental.or(legacy) {
            options.incremental_checkpoints = flag(key, value.as_ref().trim())?;
        }
        options.validate()?;
        Ok(options)
    }

    pub fn validate(&self) -> Result<()> {
        for (key, size) in [
            ("writebuffer.size", self.write_buffer_size),
            ("block.cache-size", self.block_cache_size),
            ("block.blocksize", self.block_size),
            ("block.metadata-blocksize", self.metadata_block_size),
            (
                "compaction.level.target-file-size-base",
                self.target_file_size_base,
            ),
            (
                "compaction.level.max-size-level-base",
                self.max_size_level_base,
            ),
        ] {
            if size == 0 || size > i64::MAX as u64 {
                return Err(invalid(key, "must be a positive Flink MemorySize"));
            }
        }
        for (key, count) in [
            ("writebuffer.count", self.max_write_buffer_number),
            (
                "writebuffer.number-to-merge",
                self.min_write_buffer_number_to_merge,
            ),
            ("thread.num", self.max_background_threads),
            (
                "executor.read-io-parallelism",
                self.executor_read_io_parallelism,
            ),
            (
                "executor.write-io-parallelism",
                self.executor_write_io_parallelism,
            ),
        ] {
            if count == 0 || count > i32::MAX as usize {
                return Err(invalid(key, "must be a positive 32-bit integer"));
            }
        }
        if self.min_write_buffer_number_to_merge > self.max_write_buffer_number {
            return Err(invalid(
                "writebuffer.number-to-merge",
                "must not exceed writebuffer.count",
            ));
        }
        if self
            .write_buffer_size
            .checked_mul(self.max_write_buffer_number as u64)
            .is_none()
        {
            return Err(invalid(
                "writebuffer.size",
                "times writebuffer.count overflows the byte budget",
            ));
        }
        if !self.bloom_filter_bits_per_key.is_finite() || self.bloom_filter_bits_per_key <= 0.0 {
            return Err(invalid(
                "bloom-filter.bits-per-key",
                "must be finite and positive",
            ));
        }
        if self.max_open_files != -1 && self.max_open_files <= 0 {
            return Err(invalid("files.open", "must be -1 or positive"));
        }
        for (key, size) in [
            ("cache.size-based-limit", self.cache_size_based_limit),
            ("cache.reserve-size", self.cache_reserve_size),
            ("write-batch-size", self.write_batch_size),
        ] {
            if size > i64::MAX as u64 {
                return Err(invalid(key, "exceeds the Flink MemorySize range"));
            }
        }
        if self.cache_size_based_limit != 0 && self.cache_reserve_size > self.cache_size_based_limit
        {
            return Err(invalid(
                "cache.reserve-size",
                "must not exceed an enabled cache.size-based-limit",
            ));
        }
        Ok(())
    }

    /// Project the settings supported by the local segment engine. Each
    /// background reader opens one input file at a time.
    pub fn to_tuning(&self) -> Result<ForStTuning> {
        self.validate()?;
        let workers = self
            .max_background_threads
            .min(usize::try_from(self.max_open_files).unwrap_or(usize::MAX));
        // The coalesced journal can flush once enough buffers are ready.
        // Flink's byte threshold must never become a number of requests.
        let merge_bytes = self.write_buffer_size * self.min_write_buffer_number_to_merge as u64;
        Ok(ForStTuning {
            write_buffer_size: if self.write_batch_size == 0 {
                merge_bytes
            } else {
                merge_bytes.min(self.write_batch_size)
            },
            max_background_compactions: workers,
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, HashMap};

    #[test]
    fn flink_defaults_and_local_projection() -> Result<()> {
        let c = ForStConfigurableOptions::from_config(&BTreeMap::<String, String>::new())?;
        assert_eq!(c, ForStConfigurableOptions::default());
        assert_eq!(c.write_buffer_size, 64 * MIB);
        assert_eq!(
            (
                c.max_write_buffer_number,
                c.min_write_buffer_number_to_merge
            ),
            (2, 1)
        );
        assert_eq!(
            (c.block_cache_size, c.block_size, c.metadata_block_size),
            (8 * MIB, 4096, 4096)
        );
        assert!(!c.use_bloom_filter);
        assert_eq!(c.bloom_filter_bits_per_key, 10.0);
        assert_eq!(c.compaction_style, ForStCompactionStyle::Level);
        assert_eq!((c.max_background_threads, c.max_open_files), (2, -1));
        assert_eq!(
            (c.target_file_size_base, c.max_size_level_base),
            (64 * MIB, 256 * MIB)
        );
        assert!(!c.incremental_checkpoints);
        let tuning = c.to_tuning()?;
        assert_eq!(tuning.max_background_compactions, 2);
        assert_eq!(
            (c.cache_size_based_limit, c.cache_reserve_size),
            (0, 256 * MIB)
        );
        assert_eq!(c.write_batch_size, 2 * MIB);
        assert_eq!(
            (
                c.executor_read_io_parallelism,
                c.executor_write_io_parallelism
            ),
            (3, 1)
        );
        assert!(!c.executor_coordinator_inline);
        assert_eq!(tuning.write_batch_size, 1024);
        assert_eq!(tuning.write_buffer_size, 2 * MIB);
        Ok(())
    }

    #[test]
    fn parses_flink_keys_binary_sizes_and_checkpoint_precedence() -> Result<()> {
        let map = HashMap::from([
            ("state.backend.forst.writebuffer.size", " 32 MB "),
            ("state.backend.forst.writebuffer.count", "5"),
            ("state.backend.forst.writebuffer.number-to-merge", "3"),
            ("state.backend.forst.block.cache-size", "2 mebibytes"),
            ("state.backend.forst.block.blocksize", "8192"),
            ("state.backend.forst.block.metadata-blocksize", "16k"),
            ("state.backend.forst.use-bloom-filter", "TRUE"),
            ("state.backend.forst.bloom-filter.bits-per-key", "7.5"),
            ("state.backend.forst.compaction.style", "UNIVERSAL"),
            ("state.backend.forst.thread.num", "4"),
            ("state.backend.forst.files.open", "3"),
            (
                "state.backend.forst.compaction.level.target-file-size-base",
                "1g",
            ),
            (
                "state.backend.forst.compaction.level.max-size-level-base",
                "2 GiB",
            ),
            ("state.backend.forst.cache.size-based-limit", "1 GB"),
            ("state.backend.forst.cache.reserve-size", "128m"),
            ("state.backend.forst.write-batch-size", "32kb"),
            ("state.backend.forst.executor.read-io-parallelism", "6"),
            ("state.backend.forst.executor.write-io-parallelism", "2"),
            ("state.backend.forst.executor.inline-coordinator", "True"),
            ("execution.checkpointing.incremental", "true"),
            ("state.backend.incremental", "false"),
            ("state.backend.rocksdb.files.open", "bad"),
        ]);
        let c = ForStConfigurableOptions::from_config(&map)?;
        assert_eq!(
            c,
            ForStConfigurableOptions {
                write_buffer_size: 32 * MIB,
                max_write_buffer_number: 5,
                min_write_buffer_number_to_merge: 3,
                block_cache_size: 2 * MIB,
                block_size: 8192,
                metadata_block_size: 16384,
                use_bloom_filter: true,
                bloom_filter_bits_per_key: 7.5,
                compaction_style: ForStCompactionStyle::Universal,
                max_background_threads: 4,
                max_open_files: 3,
                target_file_size_base: 1024 * MIB,
                max_size_level_base: 2048 * MIB,
                cache_size_based_limit: 1024 * MIB,
                cache_reserve_size: 128 * MIB,
                write_batch_size: 32768,
                executor_read_io_parallelism: 6,
                executor_write_io_parallelism: 2,
                executor_coordinator_inline: true,
                incremental_checkpoints: true,
            }
        );
        assert_eq!(c.to_tuning()?.max_background_compactions, 3);
        let alias = ForStConfigurableOptions::from_config(BTreeMap::from([
            ("state.backend.incremental".to_owned(), "true".to_owned()),
            (
                "state.backend.forst.compaction.style".to_owned(),
                "fifo".to_owned(),
            ),
        ]))?;
        assert!(alias.incremental_checkpoints);
        assert_eq!(alias.compaction_style, ForStCompactionStyle::Fifo);
        Ok(())
    }

    #[test]
    fn rejects_invalid_sizes_counts_and_non_finite_filters() {
        for (suffix, value) in [
            ("writebuffer.size", "0 MB"),
            ("writebuffer.size", "2.5mb"),
            ("writebuffer.size", "1 blob"),
            ("writebuffer.size", "9223372036854775808"),
            ("writebuffer.size", "18446744073709551615tb"),
            ("writebuffer.count", "0"),
            ("writebuffer.count", "2147483648"),
            ("writebuffer.number-to-merge", "0"),
            ("writebuffer.number-to-merge", "3"),
            ("block.cache-size", "0"),
            ("block.blocksize", "0"),
            ("block.metadata-blocksize", "0"),
            ("use-bloom-filter", "yes"),
            ("bloom-filter.bits-per-key", "-0.5"),
            ("bloom-filter.bits-per-key", "0"),
            ("bloom-filter.bits-per-key", "NaN"),
            ("bloom-filter.bits-per-key", "inf"),
            ("compaction.style", "UNKNOWN"),
            ("compaction.level.target-file-size-base", "0"),
            ("compaction.level.max-size-level-base", "0"),
            ("thread.num", "0"),
            ("files.open", "-2"),
            ("files.open", "0"),
            ("executor.read-io-parallelism", "0"),
            ("executor.write-io-parallelism", "0"),
            ("executor.inline-coordinator", "1"),
            ("cache.reserve-size", "-1"),
            ("write-batch-size", "-1mb"),
        ] {
            let key = format!("state.backend.forst.{suffix}");
            let error = ForStConfigurableOptions::from_config([(key, value)]).unwrap_err();
            assert_eq!(error.code, ErrorCode::Config);
            assert!(error.message.contains(suffix), "{error}");
        }
        let invalid = ForStConfigurableOptions {
            write_buffer_size: i64::MAX as u64,
            max_write_buffer_number: 3,
            ..Default::default()
        };
        assert_eq!(invalid.to_tuning().unwrap_err().code, ErrorCode::Config);
        assert_eq!(
            ForStConfigurableOptions::from_config([("execution.checkpointing.incremental", "1")])
                .unwrap_err()
                .code,
            ErrorCode::Config
        );
    }

    #[test]
    fn cache_and_batch_zero_sentinels_leave_other_limits_in_force() -> Result<()> {
        let mut c = ForStConfigurableOptions::from_config([
            ("state.backend.forst.cache.size-based-limit", "64mb"),
            ("state.backend.forst.cache.reserve-size", "64mb"),
            ("state.backend.forst.write-batch-size", "0"),
            ("state.backend.forst.writebuffer.number-to-merge", "2"),
        ])?;
        assert_eq!(c.to_tuning()?.write_buffer_size, 128 * MIB);
        c.cache_reserve_size += 1;
        let err = c.validate().unwrap_err();
        assert_eq!(err.code, ErrorCode::Config);
        assert!(err.message.contains("cache.reserve-size"));
        c.cache_reserve_size = 0;
        c.validate()?;
        c.cache_size_based_limit = 0;
        c.validate()
    }
}

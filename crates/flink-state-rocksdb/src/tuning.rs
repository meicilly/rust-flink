use rh_common_error::{ErrorCode, Result, RhError};

/// Local engine limits. The coalesced journal is flushed at the smaller of
/// the write batch target and the total budget of the configured buffers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RocksDBTuning {
    /// Sync each write to the local manifest. By default writes stay in
    /// memory until a batch flush, checkpoint or savepoint.
    pub write_sync_wal: bool,
    /// Bytes per buffer. Buffers share one sorted map so overwrites coalesce.
    pub write_buffer_size: u64,
    pub max_write_buffer_number: usize,
    pub async_compaction_enabled: bool,
    /// Number of uncompacted delta SSTs needed to schedule a merge.
    pub compaction_l0_trigger: usize,
    /// Maximum parallel merge workers per database.
    pub max_background_compactions: usize,
    /// Soft byte limit per output SST. A single cell is never split.
    pub compaction_target_file_size: u64,
}

impl Default for RocksDBTuning {
    fn default() -> Self {
        Self {
            write_sync_wal: false,
            write_buffer_size: 1024 * 1024,
            max_write_buffer_number: 2,
            async_compaction_enabled: true,
            compaction_l0_trigger: 4,
            max_background_compactions: 1,
            compaction_target_file_size: 2 * 1024 * 1024,
        }
    }
}

impl RocksDBTuning {
    pub fn with_write_sync_wal(mut self, enabled: bool) -> Self {
        self.write_sync_wal = enabled;
        self
    }

    pub fn with_write_buffer_size(mut self, bytes: u64) -> Self {
        self.write_buffer_size = bytes;
        self
    }

    pub fn with_max_write_buffer_number(mut self, count: usize) -> Self {
        self.max_write_buffer_number = count;
        self
    }

    pub fn with_async_compaction_enabled(mut self, enabled: bool) -> Self {
        self.async_compaction_enabled = enabled;
        self
    }

    pub fn with_compaction_l0_trigger(mut self, files: usize) -> Self {
        self.compaction_l0_trigger = files;
        self
    }

    pub fn with_max_background_compactions(mut self, workers: usize) -> Self {
        self.max_background_compactions = workers;
        self
    }

    pub fn with_compaction_target_file_size(mut self, bytes: u64) -> Self {
        self.compaction_target_file_size = bytes;
        self
    }

    pub fn validate(&self) -> Result<()> {
        if self.write_buffer_size == 0
            || self.max_write_buffer_number == 0
            || self.compaction_l0_trigger < 2
            || self.max_background_compactions == 0
            || self.compaction_target_file_size == 0
        {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid RocksDB buffer or compaction limit",
            ));
        }
        Ok(())
    }

    pub(crate) fn batch_limit(self, batch: Option<u64>) -> u64 {
        batch.unwrap_or(256 * 1024).min(
            self.write_buffer_size
                .saturating_mul(self.max_write_buffer_number as u64),
        )
    }
}

/// Local gauges and counters since open. Flushes count automatic batch flushes,
/// excluding private files prepared for checkpoints.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RocksDBStats {
    pub buffered_bytes: u64,
    pub flushes: u64,
    pub live_files: usize,
    pub l0_files: usize,
    pub compaction_running: bool,
    pub compactions: u64,
    pub last_compaction_workers: usize,
    pub compaction_failures: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_target_is_bounded_by_the_write_buffers() {
        let defaults = RocksDBTuning::default();
        assert!(!defaults.write_sync_wal);
        assert_eq!(defaults.batch_limit(None), 256 * 1024);
        assert_eq!(defaults.write_buffer_size, 1024 * 1024);
        assert_eq!(defaults.max_write_buffer_number, 2);
        assert!(defaults.async_compaction_enabled);
        assert_eq!(defaults.compaction_l0_trigger, 4);
        assert_eq!(defaults.max_background_compactions, 1);
        assert_eq!(defaults.compaction_target_file_size, 2 * 1024 * 1024);
        let small = defaults
            .with_write_buffer_size(100)
            .with_max_write_buffer_number(3);
        assert_eq!(small.batch_limit(None), 300);
        assert_eq!(small.batch_limit(Some(200)), 200);
        for invalid in [
            small.with_write_buffer_size(0),
            small.with_max_write_buffer_number(0),
            small.with_compaction_l0_trigger(1),
            small.with_max_background_compactions(0),
            small.with_compaction_target_file_size(0),
        ] {
            assert_eq!(invalid.validate().unwrap_err().code, ErrorCode::Config);
        }
    }
}

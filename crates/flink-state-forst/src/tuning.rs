use rh_common_error::{ErrorCode, Result, RhError};

/// Limits for the local segment engine. A request batch is committed in order
/// before any completion is sent. Either limit can flush the durable journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForStTuning {
    /// Successful write requests, including repeated writes to the same cell.
    pub write_batch_size: usize,
    /// Bytes in the coalesced journal.
    pub write_buffer_size: u64,
    pub async_compaction_enabled: bool,
    /// Number of uncompacted delta files needed to start a merge.
    pub compaction_l0_trigger: usize,
    /// Maximum parallel merge workers per database.
    pub max_background_compactions: usize,
}

impl Default for ForStTuning {
    fn default() -> Self {
        Self {
            write_batch_size: 1024,
            write_buffer_size: 256 * 1024,
            async_compaction_enabled: true,
            compaction_l0_trigger: 4,
            max_background_compactions: 1,
        }
    }
}

impl ForStTuning {
    pub fn with_write_batch_size(mut self, writes: usize) -> Self {
        self.write_batch_size = writes;
        self
    }

    pub fn with_write_buffer_size(mut self, bytes: u64) -> Self {
        self.write_buffer_size = bytes;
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

    pub fn validate(&self) -> Result<()> {
        if self.write_batch_size == 0
            || self.write_buffer_size == 0
            || self.compaction_l0_trigger < 2
            || self.max_background_compactions == 0
        {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid ForSt buffer or compaction limit",
            ));
        }
        Ok(())
    }
}

/// Local counters since open and gauges for the current live manifest. Private
/// checkpoint files are excluded from automatic flush and L0 counts.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ForStStats {
    pub buffered_writes: usize,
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
    fn defaults_and_invalid_engine_limits() {
        let tuning = ForStTuning::default();
        assert_eq!(tuning.write_batch_size, 1024);
        assert_eq!(tuning.write_buffer_size, 256 * 1024);
        assert!(tuning.async_compaction_enabled);
        assert_eq!(tuning.compaction_l0_trigger, 4);
        assert_eq!(tuning.max_background_compactions, 1);
        assert!(tuning.validate().is_ok());
        for invalid in [
            tuning.with_write_batch_size(0),
            tuning.with_write_buffer_size(0),
            tuning.with_compaction_l0_trigger(1),
            tuning.with_max_background_compactions(0),
        ] {
            assert_eq!(invalid.validate().unwrap_err().code, ErrorCode::Config);
        }
    }
}

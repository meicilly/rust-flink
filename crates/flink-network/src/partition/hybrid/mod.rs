//! Hybrid shuffle publishes buffers in order while producers are running.
//! Full mirrors each buffer to disk. Selective only spills under pressure.
//! Once any output spills, finish seals a recoverable copy of every output.
//! A wholly in-memory selective result can opt in via finish_persistent.
pub mod hs_file_data_manager;
pub mod hs_memory_data_manager;
pub mod hs_result_partition;
pub mod hs_subpartition_view;

pub use hs_file_data_manager::HsFileDataManager;
pub use hs_memory_data_manager::{HsBufferLocation, HsMemoryDataManager};
pub use hs_result_partition::HsResultPartition;
pub use hs_subpartition_view::HsSubpartitionView;

use crate::pipeline::network_error;
use crate::CompressionConfig;
use rh_common_error::Result;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HybridSpillingStrategy {
    Full,
    Selective,
}

#[derive(Debug, Clone)]
pub struct HybridShuffleConfig {
    /// Total bytes of resident payloads across all subpartitions. A larger
    /// individual buffer bypasses the cache and is read directly from disk.
    pub memory_budget_bytes: usize,
    pub buffer_size: usize,
    pub spilling_strategy: HybridSpillingStrategy,
    pub data_dir: PathBuf,
    pub compression: CompressionConfig,
}

impl HybridShuffleConfig {
    pub fn validate(&self) -> Result<()> {
        if self.memory_budget_bytes == 0 {
            return Err(network_error("empty hybrid shuffle memory budget"));
        }
        super::check_buffer_size(self.buffer_size)?;
        self.compression.validate()
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct HybridShuffleMetrics {
    pub memory_hits: u64,
    pub disk_reads: u64,
    pub spilled_buffers: u64,
    /// Encoded payload bytes, excluding index entries.
    pub spilled_bytes: u64,
}

//! Per-backend gauges and cumulative counters, sampled under the state lock.

/// Logical byte gauges include the state name, four-byte group, serialized
/// namespace and key, and the serialized value (including collection framing).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SpillStats {
    pub hot_bytes: u64,
    pub spilled_bytes: u64,
    pub hot_entries: usize,
    pub spilled_entries: usize,
    /// Entries moved to disk, including writes too large for the hot tier.
    pub spill_count: u64,
    /// Demand reads from disk. Snapshot and compaction scans are excluded.
    pub reload_count: u64,
    pub compaction_count: u64,
    pub peak_hot_bytes: u64,
    /// Bytes in the live segment set, including framing and obsolete records.
    pub disk_bytes: u64,
    pub dead_bytes: u64,
    pub segment_count: usize,
}

pub type SpillMetrics = SpillStats;

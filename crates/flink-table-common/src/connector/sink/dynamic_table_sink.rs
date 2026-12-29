use crate::{ChangelogMode, RowData};
use rh_common_error::Result;

pub trait DynamicTableSink: Send + Sync {
    fn as_summary_string(&self) -> String;
    fn changelog_mode(&self, requested_mode: &ChangelogMode) -> ChangelogMode;
    /// Write a bounded batch and report the number of affected rows.
    fn write_rows(&self, rows: &[RowData]) -> Result<u64>;
}

use crate::{ChangelogMode, RowData};
use rh_common_error::Result;

pub trait DynamicTableSource: Send + Sync {
    fn as_summary_string(&self) -> String;
    fn changelog_mode(&self) -> ChangelogMode;
    /// Read one bounded snapshot for the local Table API.
    fn scan_rows(&self) -> Result<Vec<RowData>>;
}

use super::*;
use crate::{
    common::SplitQueue, AsyncLookupFunction, Boundedness, InputStatus, LookupContext,
    LookupOptions, LookupTableSource, ReaderOutput, Source, SourceReader, SourceSplit,
};
use flink_table_common::{ChangelogMode, DynamicTableSource};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

pub struct JdbcSource {
    pool: JdbcConnectionPool,
    table: String,
    projection: Option<Vec<usize>>,
    limit: usize,
    part: usize,
    parts: usize,
    lookup_options: LookupOptions,
    lookup_endpoint: Option<String>,
    pub(super) schema_width: Option<usize>,
}
impl JdbcSource {
    pub fn new(pool: JdbcConnectionPool, table: impl Into<String>) -> Self {
        Self {
            pool,
            table: table.into(),
            projection: None,
            limit: usize::MAX,
            part: 0,
            parts: 1,
            lookup_options: LookupOptions::default(),
            lookup_endpoint: None,
            schema_width: None,
        }
    }
    pub fn with_lookup_options(mut self, options: LookupOptions) -> Self {
        self.lookup_options = options;
        self
    }
    /// Route lookups to a TCP lookup service while keeping scans in the local pool.
    pub fn with_lookup_endpoint(mut self, address: impl ToString) -> Self {
        self.lookup_endpoint = Some(address.to_string());
        self
    }
    pub fn with_projection(mut self, p: Vec<usize>) -> Self {
        self.projection = Some(p);
        self
    }
    pub fn with_limit(mut self, n: usize) -> Self {
        self.limit = n;
        self
    }
    pub fn with_partition(mut self, part: usize, parts: usize) -> Result<Self> {
        if part >= parts {
            return Err(invalid("invalid JDBC partition"));
        }
        self.part = part;
        self.parts = parts;
        Ok(self)
    }
}
impl LookupTableSource for JdbcSource {
    fn create_async_lookup_function(
        &self,
        context: &LookupContext,
    ) -> Result<Arc<dyn AsyncLookupFunction>> {
        let mut context = context.clone();
        if context.projected_fields.is_none() {
            context.projected_fields.clone_from(&self.projection);
        }
        context.validate(self.schema_width)?;
        let options = self.lookup_options.clone();
        let lookup = match &self.lookup_endpoint {
            Some(address) => {
                JdbcRowDataLookupFunction::new_tcp(address, &self.table, context, options)?
            }
            None => {
                JdbcRowDataLookupFunction::new(self.pool.clone(), &self.table, context, options)?
            }
        };
        Ok(Arc::new(lookup))
    }

    fn lookup_options(&self) -> &LookupOptions {
        &self.lookup_options
    }
}

impl DynamicTableSource for JdbcSource {
    fn as_summary_string(&self) -> String {
        "jdbc".into()
    }
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
    fn scan_rows(&self) -> Result<Vec<RowData>> {
        self.pool
            .acquire()?
            .try_query(&self.table)?
            .into_iter()
            .skip(self.part)
            .step_by(self.parts)
            .take(self.limit)
            .map(|row| match &self.projection {
                Some(p) => project(&row, p),
                None => Ok(row),
            })
            .collect()
    }
}

/// A bounded scan already materializes its rows. Keep the unread part of that
/// snapshot in the split so a restore cannot skip or duplicate concurrent edits.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JdbcSplit {
    id: String,
    rows: VecDeque<RowData>,
}

impl SourceSplit for JdbcSplit {
    fn split_id(&self) -> &str {
        &self.id
    }
}

impl Source<RowData> for JdbcSource {
    type Split = JdbcSplit;
    type EnumCheckpoint = Vec<JdbcSplit>;
    type Enumerator = SplitQueue<JdbcSplit>;
    type Reader = JdbcReader;

    fn boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }

    fn create_enumerator(&self) -> Result<Self::Enumerator> {
        let split = JdbcSplit {
            id: format!("{}-{}-{}", self.table, self.part, self.parts),
            rows: self.scan_rows()?.into(),
        };
        Ok(SplitQueue(VecDeque::from([split])))
    }

    fn restore_enumerator(&self, splits: Self::EnumCheckpoint) -> Result<Self::Enumerator> {
        Ok(SplitQueue(splits.into()))
    }

    fn create_reader(&self) -> Result<JdbcReader> {
        Ok(JdbcReader::default())
    }
}

#[derive(Default)]
pub struct JdbcReader {
    splits: VecDeque<JdbcSplit>,
    done: bool,
}

impl SourceReader<RowData> for JdbcReader {
    type Split = JdbcSplit;

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<RowData>) -> Result<InputStatus> {
        let Some(split) = self.splits.front_mut() else {
            return Ok(if self.done {
                InputStatus::EndOfInput
            } else {
                InputStatus::NothingAvailable
            });
        };
        output.collect(split.rows[0].clone(), None)?;
        split.rows.pop_front();
        if split.rows.is_empty() {
            self.splits.pop_front();
        }
        Ok(InputStatus::MoreAvailable)
    }

    fn add_splits(&mut self, splits: Vec<JdbcSplit>) -> Result<()> {
        self.splits
            .extend(splits.into_iter().filter(|s| !s.rows.is_empty()));
        Ok(())
    }

    fn notify_no_more_splits(&mut self) -> Result<()> {
        self.done = true;
        Ok(())
    }

    fn snapshot_state(&self, _: u64) -> Result<Vec<JdbcSplit>> {
        Ok(self.splits.iter().cloned().collect())
    }

    fn close(&mut self) -> Result<()> {
        self.splits.clear();
        self.done = true;
        Ok(())
    }
}

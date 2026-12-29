use crate::{
    common::{invalid, SplitQueue},
    Boundedness, InputStatus, ReaderOutput, Source, SourceReader, SourceSplit,
};
use flink_table_common::{FieldValue as V, LogicalType as L, RowData, Schema};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

#[derive(Debug, Clone)]
pub struct DatagenOptions {
    pub number_of_rows: Option<u64>,
    pub rows_per_second: u64,
    pub seed: u64,
    pub splits: u32,
}
impl Default for DatagenOptions {
    fn default() -> Self {
        Self {
            number_of_rows: None,
            rows_per_second: 10000,
            seed: 0,
            splits: 1,
        }
    }
}
#[derive(Clone)]
pub struct DatagenSource {
    schema: Schema,
    pub(crate) options: DatagenOptions,
}
impl DatagenSource {
    pub fn new(schema: Schema, options: DatagenOptions) -> Result<Self> {
        if options.splits == 0 || options.rows_per_second == 0 {
            return Err(invalid("splits and rows-per-second must be positive"));
        }
        Ok(Self { schema, options })
    }
    pub fn row_at(&self, index: u64) -> RowData {
        let n = self.options.seed.wrapping_add(index);
        RowData::insert(
            self.schema
                .columns
                .iter()
                .map(|c| match c.data_type {
                    L::Boolean => V::Boolean(n & 1 != 0),
                    L::TinyInt => V::TinyInt(n as i8),
                    L::SmallInt => V::SmallInt(n as i16),
                    L::Int => V::Int(n as i32),
                    L::BigInt => V::BigInt(n as i64),
                    L::Float => V::Float(n as f32),
                    L::Double => V::Double(n as f64),
                    L::VarChar => V::VarChar(format!("{}-{n}", c.name)),
                    L::VarBinary => V::VarBinary(n.to_be_bytes().to_vec()),
                    L::Timestamp { .. } => V::Timestamp(n as i64),
                    L::Decimal { precision, .. } => {
                        V::BigInt((n % 10u64.saturating_pow(precision.into())) as i64)
                    }
                })
                .collect(),
        )
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatagenSplit {
    id: String,
    pub next: u64,
    pub end: u64,
    pub step: u64,
}
impl SourceSplit for DatagenSplit {
    fn split_id(&self) -> &str {
        &self.id
    }
}
impl Source<RowData> for DatagenSource {
    type Split = DatagenSplit;
    type EnumCheckpoint = Vec<DatagenSplit>;
    type Reader = DatagenReader;
    type Enumerator = SplitQueue<DatagenSplit>;
    fn boundedness(&self) -> Boundedness {
        if self.options.number_of_rows.is_some() {
            Boundedness::Bounded
        } else {
            Boundedness::ContinuousUnbounded
        }
    }
    fn create_enumerator(&self) -> Result<Self::Enumerator> {
        let end = self.options.number_of_rows.unwrap_or(u64::MAX);
        let step = u64::from(self.options.splits);
        Ok(SplitQueue(
            (0..step.min(end))
                .map(|next| DatagenSplit {
                    id: next.to_string(),
                    next,
                    end,
                    step,
                })
                .collect(),
        ))
    }
    fn restore_enumerator(&self, s: Self::EnumCheckpoint) -> Result<Self::Enumerator> {
        Ok(SplitQueue(s.into()))
    }
    fn create_reader(&self) -> Result<DatagenReader> {
        Ok(DatagenReader {
            source: self.clone(),
            splits: VecDeque::new(),
            done: false,
            ready: Instant::now(),
        })
    }
}
pub struct DatagenReader {
    source: DatagenSource,
    splits: VecDeque<DatagenSplit>,
    done: bool,
    ready: Instant,
}
impl SourceReader<RowData> for DatagenReader {
    type Split = DatagenSplit;
    fn poll_next(&mut self, out: &mut dyn ReaderOutput<RowData>) -> Result<InputStatus> {
        let Some(s) = self.splits.front_mut() else {
            return Ok(if self.done {
                InputStatus::EndOfInput
            } else {
                InputStatus::NothingAvailable
            });
        };
        let now = Instant::now();
        if now < self.ready {
            return Ok(InputStatus::NothingAvailable);
        }
        out.collect(self.source.row_at(s.next), None)?;
        self.ready =
            now + Duration::from_secs_f64(1.0 / self.source.options.rows_per_second as f64);
        s.next = s.next.saturating_add(s.step);
        if s.next >= s.end {
            self.splits.pop_front();
        } else {
            self.splits.rotate_left(1);
        }
        Ok(InputStatus::MoreAvailable)
    }
    fn add_splits(&mut self, s: Vec<DatagenSplit>) -> Result<()> {
        if s.iter().any(|s| s.step == 0 || s.next >= s.end) {
            return Err(invalid("invalid datagen split"));
        }
        self.splits.extend(s);
        Ok(())
    }
    fn notify_no_more_splits(&mut self) -> Result<()> {
        self.done = true;
        Ok(())
    }
    fn snapshot_state(&self, _: u64) -> Result<Vec<DatagenSplit>> {
        Ok(self.splits.iter().cloned().collect())
    }
    fn close(&mut self) -> Result<()> {
        self.splits.clear();
        self.done = true;
        Ok(())
    }
}

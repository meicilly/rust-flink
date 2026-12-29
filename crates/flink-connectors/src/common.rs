use crate::{SourceSplit, SplitAssignment, SplitEnumerator};
use flink_table_common::{DynamicTableFactoryContext as Context, RowData, Schema};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::VecDeque;

pub(crate) fn invalid(msg: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, msg)
}
pub(crate) fn required<'a>(c: &'a Context, key: &str) -> Result<&'a str> {
    c.options()
        .get(key)
        .map(String::as_str)
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| invalid(format!("missing or empty {key}")))
}
pub(crate) fn number<T: std::str::FromStr>(c: &Context, key: &str, default: T) -> Result<T> {
    c.options().get(key).map_or(Ok(default), |s| {
        s.parse().map_err(|_| invalid(format!("invalid {key}")))
    })
}
pub(crate) fn batch_size(c: &Context) -> Result<usize> {
    let n = number(c, "sink.buffer-flush.max-rows", 1000)?;
    Ok(if n == 0 { usize::MAX } else { n })
}
pub(crate) fn keys(s: &Schema) -> Result<Vec<usize>> {
    s.primary_key
        .iter()
        .map(|k| {
            s.index_of(k)
                .ok_or_else(|| invalid(format!("unknown key {k}")))
        })
        .collect()
}
pub(crate) fn project(row: &RowData, cols: &[usize]) -> Result<RowData> {
    Ok(RowData::with_kind(
        row.kind,
        cols.iter()
            .map(|&i| {
                row.get(i)
                    .cloned()
                    .ok_or_else(|| invalid("invalid field index"))
            })
            .collect::<Result<_>>()?,
    ))
}
macro_rules! factory {
    ($ty:ty,$id:literal,[$($req:literal),*],[$($opt:literal),*] $(, $extra:expr)?)=>{
        impl flink_table_common::Factory for $ty {
            fn factory_identifier(&self)->&str{$id}
            fn required_options(&self)->Vec<flink_table_common::ConfigOption>{vec![$(flink_table_common::ConfigOption::new($req)),*]}
            fn optional_options(&self)->Vec<flink_table_common::ConfigOption>{
                [$(flink_table_common::ConfigOption::new($opt)),*]
                    .into_iter()$(.chain($extra))?.collect()
            }
        }
        impl flink_table_common::DynamicTableFactory for $ty {}
    }
}
pub(crate) use factory;

pub struct SplitQueue<S>(pub(crate) VecDeque<S>);
impl<S: SourceSplit + Clone> SplitEnumerator for SplitQueue<S> {
    type Split = S;
    type Checkpoint = Vec<S>;
    fn handle_split_request(&mut self, _: u32) -> Result<SplitAssignment<S>> {
        Ok(self
            .0
            .pop_front()
            .map_or(SplitAssignment::NoMoreSplits, SplitAssignment::Split))
    }
    fn add_splits_back(&mut self, s: Vec<S>, _: u32) -> Result<()> {
        self.0.extend(s);
        Ok(())
    }
    fn snapshot_state(&self, _: u64) -> Result<Vec<S>> {
        Ok(self.0.iter().cloned().collect())
    }
}

//! MIN and MAX on a column share one MapState per (group, window, column).
//! Only the current extreme lives in the scalar accumulator. Scanning the
//! candidates is necessary only on removal of the last copy of that extreme.

use super::{change_count, invalid, Accumulator, AggregateCall, TableState};
use crate::key::encode_fields;
use bytes::Bytes;
use flink_core::{BytesSerializer, LongSerializer, MapState, MapStateDescriptor};
use flink_table_common::FieldValue;
use rh_common_error::Result;
use std::{
    collections::{btree_map::Entry, BTreeMap},
    sync::Arc,
};

type Counts = Arc<dyn MapState<Bytes, i64>>;

fn counts(state: &mut TableState<Accumulator>, key: &Bytes, column: usize) -> Result<Counts> {
    state.scoped_map(
        key,
        &MapStateDescriptor::new(
            format!("table.frequencies.{column}"),
            Arc::new(BytesSerializer),
            Arc::new(LongSerializer),
        ),
    )
}

pub(super) struct Updates<'a> {
    state: &'a mut TableState<Accumulator>,
    key: &'a Bytes,
    changes: BTreeMap<usize, Change>,
}

pub(super) struct Change {
    counts: Counts,
    value: Bytes,
    count: i64,
}

impl<'a> Updates<'a> {
    pub fn new(state: &'a mut TableState<Accumulator>, key: &'a Bytes) -> Self {
        Self {
            state,
            key,
            changes: BTreeMap::new(),
        }
    }

    // Stage the new counts until every expression has accepted the row.
    pub fn change(&mut self, column: usize, field: &FieldValue, add: bool) -> Result<&Change> {
        Ok(match self.changes.entry(column) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let counts = counts(self.state, self.key, column)?;
                let value = Bytes::from(encode_fields(std::slice::from_ref(field)));
                let count = change_count(counts.get(&value)?.unwrap_or(0), add)?;
                entry.insert(Change {
                    counts,
                    value,
                    count,
                })
            }
        })
    }

    pub fn commit(self) -> Result<()> {
        for Change {
            counts,
            value,
            count,
        } in self.changes.into_values()
        {
            if count == 0 {
                counts.remove(&value)?;
            } else {
                counts.put(value, count)?;
            }
        }
        Ok(())
    }
}

impl Change {
    pub fn update_best(&self, best: &mut Option<Bytes>, is_min: bool) -> Result<()> {
        let Some(current) = best else {
            *best = Some(self.value.clone());
            return Ok(());
        };
        if current.first() != self.value.first() {
            return Err(invalid("MIN/MAX input type changed"));
        }
        if self.count == 0 && *current == self.value {
            let remaining = self.counts.keys()?.into_iter().filter(|v| *v != self.value);
            *best = if is_min {
                remaining.min()
            } else {
                remaining.max()
            };
        } else if (is_min && self.value < *current) || (!is_min && self.value > *current) {
            *current = self.value.clone();
        }
        Ok(())
    }
}

impl TableState<Accumulator> {
    pub fn clear_window(&mut self, key: &Bytes, calls: &[AggregateCall]) -> Result<()> {
        for call in calls {
            if let AggregateCall::Min(i) | AggregateCall::Max(i) = call {
                counts(self, key, *i)?.clear()?;
            }
        }
        self.entries.remove(key)
    }
}

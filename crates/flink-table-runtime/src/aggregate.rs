//! Retractable accumulators shared by grouped and event-time window aggregation.

use crate::{column, encode_key, is_add, key_decode::decode_fields, state::TableState};
use bytes::Bytes;
use flink_core::{OperatorID, StreamRecord};
use flink_state::OperatorSubtaskState;
use flink_streaming_runtime::{OneInputStreamOperator, Output, StreamElement};
use flink_table_common::{FieldValue as V, RowData, RowKind};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Serialize;
use std::sync::Arc;

mod frequency;
mod serializer;
pub(crate) use serializer::AccumulatorSerializer;

/// Each call contributes one output column, in the order supplied. COUNT
/// returns BIGINT. SUM widens integral inputs to BIGINT and floats to DOUBLE.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize)]
pub enum AggregateCall {
    CountStar,
    Count(usize),
    Sum(usize),
    Min(usize),
    Max(usize),
}

fn invalid(reason: &str) -> RhError {
    RhError::new(ErrorCode::State, reason)
}

fn change_count(count: i64, add: bool) -> Result<i64> {
    count
        .checked_add(if add { 1 } else { -1 })
        .filter(|&n| n >= 0)
        .ok_or_else(|| invalid("aggregate count underflow or overflow"))
}

#[derive(Debug)]
enum Total {
    Empty,
    Integer(i64),
    Real(f64),
}

impl Total {
    fn apply(&mut self, value: &V, add: bool) -> Result<()> {
        *self = match (&*self, value) {
            (Self::Empty | Self::Real(_), V::Float(_) | V::Double(_)) => {
                let sum = match self {
                    Self::Real(n) => *n,
                    _ => 0.0,
                };
                let n = value.as_f64().unwrap();
                Self::Real(if add { sum + n } else { sum - n })
            }
            (
                Self::Empty | Self::Integer(_),
                V::TinyInt(_) | V::SmallInt(_) | V::Int(_) | V::BigInt(_),
            ) => {
                let sum = match self {
                    Self::Integer(n) => *n,
                    _ => 0,
                };
                let n = value.as_i64().unwrap();
                let result = if add {
                    sum.checked_add(n)
                } else {
                    sum.checked_sub(n)
                };
                Self::Integer(result.ok_or_else(|| invalid("BIGINT sum overflow"))?)
            }
            _ => return Err(invalid("SUM requires a consistent numeric type")),
        };
        Ok(())
    }
}

#[derive(Debug)]
enum Acc {
    CountStar,
    Count(i64),
    Sum { non_null: i64, total: Total },
    Extremum { non_null: i64, best: Option<Bytes> },
}

impl Acc {
    fn new(call: AggregateCall) -> Self {
        match call {
            AggregateCall::CountStar => Self::CountStar,
            AggregateCall::Count(_) => Self::Count(0),
            AggregateCall::Sum(_) => Self::Sum {
                non_null: 0,
                total: Total::Empty,
            },
            AggregateCall::Min(_) | AggregateCall::Max(_) => Self::Extremum {
                non_null: 0,
                best: None,
            },
        }
    }

    fn apply(
        &mut self,
        call: AggregateCall,
        row: &RowData,
        add: bool,
        rows: i64,
        updates: &mut frequency::Updates<'_>,
    ) -> Result<()> {
        let index = match call {
            AggregateCall::CountStar => return Ok(()),
            AggregateCall::Count(i)
            | AggregateCall::Sum(i)
            | AggregateCall::Min(i)
            | AggregateCall::Max(i) => i,
        };
        let field = column(row, index)?;
        let non_null = match self {
            Self::CountStar => unreachable!(),
            Self::Count(n) | Self::Sum { non_null: n, .. } | Self::Extremum { non_null: n, .. } => {
                n
            }
        };
        if field.is_null() {
            if *non_null > rows {
                return Err(invalid("cannot retract NULL from a group without NULLs"));
            }
            return Ok(());
        }
        *non_null = change_count(*non_null, add)?;
        match self {
            Self::CountStar | Self::Count(_) => (),
            Self::Sum { non_null, total } => {
                total.apply(field, add)?;
                if *non_null == 0 {
                    *total = Total::Empty;
                }
            }
            Self::Extremum { best, .. } => {
                let change = updates.change(index, field, add)?;
                change.update_best(best, matches!(call, AggregateCall::Min(_)))?;
            }
        }
        Ok(())
    }

    fn value(&self, rows: i64) -> Result<V> {
        Ok(match self {
            Self::CountStar => V::BigInt(rows),
            Self::Count(n) => V::BigInt(*n),
            Self::Sum { total, .. } => match total {
                Total::Empty => V::Null,
                Total::Integer(n) => V::BigInt(*n),
                Total::Real(n) => V::Double(*n),
            },
            Self::Extremum { best, .. } => match best {
                None => V::Null,
                Some(encoded) => decode_fields(encoded)?
                    .pop()
                    .ok_or_else(|| invalid("empty MIN/MAX key"))?,
            },
        })
    }
}

#[derive(Debug)]
pub(crate) struct Accumulator {
    // Independent of projected COUNTs, including when all measure columns are NULL.
    rows: i64,
    values: Vec<Acc>,
}

impl Accumulator {
    pub fn new(calls: &[AggregateCall]) -> Self {
        Self {
            rows: 0,
            values: calls.iter().copied().map(Acc::new).collect(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    pub fn apply(
        &mut self,
        calls: &[AggregateCall],
        input: &RowData,
        state: &mut TableState<Self>,
        key: &Bytes,
    ) -> Result<()> {
        let mut updates = frequency::Updates::new(state, key);
        let add = is_add(input.kind);
        self.rows = change_count(self.rows, add)?;
        for (acc, &call) in self.values.iter_mut().zip(calls) {
            acc.apply(call, input, add, self.rows, &mut updates)?;
        }
        updates.commit()
    }

    pub fn result(&self, key: &[u8]) -> Result<Vec<V>> {
        let mut fields = decode_fields(key)?;
        for acc in &self.values {
            fields.push(acc.value(self.rows)?);
        }
        Ok(fields)
    }
}

/// Emits grouping columns followed by aggregate results. A missing group
/// ignores retractions. A group's final retraction emits its previous result.
pub struct GroupAggregateOperator {
    pub(crate) id: OperatorID,
    keys: Vec<usize>,
    calls: Arc<[AggregateCall]>,
    generate_update_before: bool,
    pub(crate) state: TableState<Accumulator>,
}

impl GroupAggregateOperator {
    pub fn new(
        keys: Vec<usize>,
        calls: Vec<AggregateCall>,
        generate_update_before: bool,
    ) -> Result<Self> {
        let id = OperatorID::new();
        let calls = Arc::<[AggregateCall]>::from(calls);
        let state = TableState::new(
            id,
            ("group-v1", &keys, &*calls),
            Arc::new(AccumulatorSerializer(calls.clone())),
        )?;
        Ok(Self {
            id,
            keys,
            calls,
            generate_update_before,
            state,
        })
    }

    pub(crate) fn reset(&mut self, snapshot: Option<OperatorSubtaskState>) -> Result<()> {
        self.state = self.state.restored(self.id, snapshot)?;
        Ok(())
    }

    pub fn process(&mut self, row: &RowData) -> Result<Vec<RowData>> {
        let key = Bytes::from(encode_key(row, &self.keys)?);
        let mut acc = match self.state.entries.get(&key)? {
            Some(acc) => acc,
            None if !is_add(row.kind) => return Ok(vec![]),
            None => Accumulator::new(&self.calls),
        };
        let before = (!acc.is_empty()).then(|| acc.result(&key)).transpose()?;
        // Work on a detached accumulator. Invalid input cannot partially update state.
        acc.apply(&self.calls, row, &mut self.state, &key)?;
        if acc.is_empty() {
            self.state.entries.remove(&key)?;
            return Ok(vec![RowData::with_kind(RowKind::Delete, before.unwrap())]);
        }
        let after = acc.result(&key)?;
        self.state.entries.put(key, acc)?;
        let Some(before) = before else {
            return Ok(vec![RowData::insert(after)]);
        };
        if before == after {
            return Ok(vec![]);
        }
        let mut out = Vec::with_capacity(2);
        if self.generate_update_before {
            out.push(RowData::with_kind(RowKind::UpdateBefore, before));
        }
        out.push(RowData::with_kind(RowKind::UpdateAfter, after));
        Ok(out)
    }

    pub fn num_groups(&self) -> Result<usize> {
        Ok(self.state.entries.keys()?.len())
    }
}

impl OneInputStreamOperator<RowData> for GroupAggregateOperator {
    fn process_element(
        &mut self,
        record: StreamRecord<RowData>,
        output: &mut dyn Output<RowData>,
    ) -> Result<()> {
        for value in self.process(&record.value)? {
            output.emit(StreamElement::Record(StreamRecord {
                value,
                timestamp: record.timestamp,
            }))?;
        }
        Ok(())
    }
}

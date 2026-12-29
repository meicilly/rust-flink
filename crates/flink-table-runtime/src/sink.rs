//! Flink SinkUpsertMaterializer semantics. A sink primary key can receive
//! several live versions. Retract the first match, ignoring RowKind, and only
//! publish a retraction on removal of the tail.

use crate::{
    column, encode_key, is_add,
    key::{encode_fields, encode_payload},
    key_decode::decode_fields,
    state::TableState,
};
use bytes::Bytes;
use flink_core::{BytesSerializer, IntSerializer, OperatorID, StreamRecord, TypeSerializer};
use flink_state::OperatorSubtaskState;
use flink_streaming_runtime::{OneInputStreamOperator, Output, StreamElement};
use flink_table_common::{FieldValue, RowData, RowKind, Schema};
use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::Arc;

pub struct ChangelogSinkMaterializer {
    pub(crate) id: OperatorID,
    primary_key: Vec<usize>,
    input_upsert_key: Vec<usize>,
    pub(crate) state: TableState<History>,
}

fn invalid(reason: &str) -> RhError {
    RhError::new(ErrorCode::Config, reason)
}

#[derive(Default)]
pub(crate) struct History {
    versions: Vec<Bytes>,
    // Flink replaces an upstream-key match in place and emits it even when
    // it is not the tail. Remember that emission for view queries. An empty
    // payload denotes the common case where the tail is visible.
    visible_override: Bytes,
}

impl History {
    fn visible(&self) -> Result<RowData> {
        let value = if self.visible_override.is_empty() {
            self.versions
                .last()
                .ok_or_else(|| invalid("empty version history"))?
        } else {
            &self.visible_override
        };
        Ok(RowData::insert(decode_fields(value)?))
    }

    fn find_first(&self, row: &RowData, upsert_key: &[usize]) -> Result<Option<usize>> {
        if upsert_key.is_empty() {
            let target = encode_fields(&row.fields);
            let has_special_float = row.fields.iter().any(|field| match field {
                FieldValue::Float(n) => *n == 0.0 || n.is_nan(),
                FieldValue::Double(n) => *n == 0.0 || n.is_nan(),
                _ => false,
            });
            for (i, value) in self.versions.iter().enumerate() {
                if *value == target
                    || (has_special_float && encode_fields(&decode_fields(value)?) == target)
                {
                    return Ok(Some(i));
                }
            }
        } else {
            let target = encode_key(row, upsert_key)?;
            for (i, value) in self.versions.iter().enumerate() {
                let old = RowData::insert(decode_fields(value)?);
                if encode_key(&old, upsert_key)? == target {
                    return Ok(Some(i));
                }
            }
        }
        Ok(None)
    }

    fn add(&mut self, row: &RowData, upsert_key: &[usize]) -> Result<RowData> {
        let kind = if self.versions.is_empty() {
            RowKind::Insert
        } else {
            RowKind::UpdateAfter
        };
        let value = Bytes::from(encode_payload(&row.fields));
        let replace = if upsert_key.is_empty() {
            None
        } else {
            self.find_first(row, upsert_key)?
        };
        self.visible_override = Bytes::new();
        if let Some(i) = replace {
            if i + 1 != self.versions.len() {
                self.visible_override = value.clone();
            }
            self.versions[i] = value;
        } else {
            self.versions.push(value);
        }
        Ok(RowData::with_kind(kind, row.fields.clone()))
    }

    fn remove(&mut self, index: usize, row: &RowData) -> Result<Option<RowData>> {
        self.versions.remove(index);
        if index != self.versions.len() {
            return Ok(None);
        }
        self.visible_override = Bytes::new();
        Ok(Some(match self.versions.last() {
            None => RowData::with_kind(RowKind::Delete, row.fields.clone()),
            Some(latest) => RowData::with_kind(RowKind::UpdateAfter, decode_fields(latest)?),
        }))
    }
}

struct HistorySerializer;

impl TypeSerializer<History> for HistorySerializer {
    fn serialize(&self, value: &History, out: &mut Vec<u8>) -> Result<()> {
        let len =
            i32::try_from(value.versions.len()).map_err(|_| invalid("too many row versions"))?;
        IntSerializer.serialize(&len, out)?;
        for row in &value.versions {
            BytesSerializer.serialize(row, out)?;
        }
        BytesSerializer.serialize(&value.visible_override, out)
    }

    fn deserialize(&self, input: &mut &[u8]) -> Result<History> {
        let len = IntSerializer.deserialize(input)?;
        if len <= 0 {
            return Err(RhError::new(
                ErrorCode::Serialization,
                "invalid history length",
            ));
        }
        let mut versions = Vec::new();
        for _ in 0..len {
            versions.push(BytesSerializer.deserialize(input)?);
        }
        Ok(History {
            versions,
            visible_override: BytesSerializer.deserialize(input)?,
        })
    }
}

impl ChangelogSinkMaterializer {
    /// Match retractions against the full row. Duplicate versions are distinct.
    pub fn new(primary_key: Vec<usize>) -> Result<Self> {
        Self::with_input_upsert_key(primary_key, vec![])
    }

    /// With an upstream unique key, replace its existing version on an upsert
    /// and match its retraction even if non-key fields have changed.
    pub fn with_input_upsert_key(
        primary_key: Vec<usize>,
        input_upsert_key: Vec<usize>,
    ) -> Result<Self> {
        if primary_key.is_empty() {
            return Err(invalid("sink requires a primary key"));
        }
        let id = OperatorID::new();
        let state = TableState::new(
            id,
            ("sink-v1", &primary_key, &input_upsert_key),
            Arc::new(HistorySerializer),
        )?;
        Ok(Self {
            id,
            primary_key,
            input_upsert_key,
            state,
        })
    }

    pub fn from_schema(schema: &Schema) -> Result<Self> {
        let primary_key = schema
            .primary_key
            .iter()
            .map(|name| {
                schema
                    .index_of(name)
                    .ok_or_else(|| invalid("unknown primary key column"))
            })
            .collect::<Result<_>>()?;
        Self::new(primary_key)
    }

    pub(crate) fn reset(&mut self, snapshot: Option<OperatorSubtaskState>) -> Result<()> {
        self.state = self.state.restored(self.id, snapshot)?;
        Ok(())
    }

    pub fn process(&mut self, row: &RowData) -> Result<Option<RowData>> {
        for &i in &self.primary_key {
            if column(row, i)?.is_null() {
                return Err(invalid("NULL in sink primary key"));
            }
        }
        let key = Bytes::from(encode_key(row, &self.primary_key)?);
        let mut history = self.state.entries.get(&key)?.unwrap_or_default();
        let output = if is_add(row.kind) {
            Some(history.add(row, &self.input_upsert_key)?)
        } else {
            let Some(index) = history.find_first(row, &self.input_upsert_key)? else {
                return Ok(None);
            };
            history.remove(index, row)?
        };
        if history.versions.is_empty() {
            self.state.entries.remove(&key)?;
        } else {
            self.state.entries.put(key, history)?;
        }
        Ok(output)
    }

    /// Lookup by primary-key values, in declared order. View rows have kind INSERT.
    pub fn current(&self, key_fields: &[FieldValue]) -> Result<Option<RowData>> {
        if key_fields.len() != self.primary_key.len() || key_fields.iter().any(FieldValue::is_null)
        {
            return Err(invalid("invalid sink lookup key"));
        }
        self.state
            .entries
            .get(&encode_fields(key_fields).into())?
            .map(|history| history.visible())
            .transpose()
    }

    /// Return the current INSERT rows in ascending primary-key order.
    pub fn current_view(&self) -> Result<Vec<RowData>> {
        let mut entries = self.state.entries.entries()?;
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        entries
            .into_iter()
            .map(|(_, history)| history.visible())
            .collect()
    }
}

impl OneInputStreamOperator<RowData> for ChangelogSinkMaterializer {
    fn process_element(
        &mut self,
        record: StreamRecord<RowData>,
        output: &mut dyn Output<RowData>,
    ) -> Result<()> {
        if let Some(change) = self.process(&record.value)? {
            output.emit(StreamElement::Record(record.replace(change)))?;
        }
        Ok(())
    }
}

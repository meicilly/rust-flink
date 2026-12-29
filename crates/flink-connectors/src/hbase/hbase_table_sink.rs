use super::*;
use flink_table_common::{ChangelogMode, DynamicTableSink, RowData, RowKind};
pub struct HBaseTableSink {
    store: HBaseStore,
    schema: Schema,
    key: usize,
    pub(super) batch: usize,
}
impl HBaseTableSink {
    pub fn new(store: HBaseStore, schema: Schema) -> Result<Self> {
        Ok(Self {
            store,
            key: row_key_index(&schema)?,
            schema,
            batch: 1000,
        })
    }
    fn mutation(&self, r: &RowData) -> Result<(bool, HBaseRow)> {
        let mut row = HBaseRow::new(encode_key(
            r.get(self.key).ok_or_else(|| invalid("missing row key"))?,
        )?);
        if r.kind == RowKind::Delete {
            return Ok((true, row));
        }
        if r.kind == RowKind::UpdateBefore || r.arity() != self.schema.columns.len() {
            return Err(invalid("invalid HBase mutation"));
        }
        for (i, c) in self.schema.columns.iter().enumerate() {
            if i != self.key {
                let (f, q) = cell(&c.name);
                row.put(f, q, r.fields[i].clone());
            }
        }
        Ok((false, row))
    }
}
impl DynamicTableSink for HBaseTableSink {
    fn as_summary_string(&self) -> String {
        "hbase".into()
    }
    fn changelog_mode(&self, _: &ChangelogMode) -> ChangelogMode {
        ChangelogMode::upsert()
    }
    fn write_rows(&self, rows: &[RowData]) -> Result<u64> {
        for batch in rows.chunks(self.batch) {
            let mutations = batch
                .iter()
                .map(|r| self.mutation(r))
                .collect::<Result<Vec<_>>>()?;
            let mut data = self.store.0.write().unwrap();
            for (delete, row) in mutations {
                if delete {
                    data.remove(&row.row_key);
                } else {
                    data.insert(row.row_key.clone(), row);
                }
            }
        }
        Ok(rows.len() as u64)
    }
}

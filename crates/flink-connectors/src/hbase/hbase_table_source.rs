use super::*;
use crate::{AsyncLookupFunction, LookupContext, LookupOptions, LookupTableSource};
use flink_table_common::{ChangelogMode, DynamicTableSource, RowData};
pub struct HBaseTableSource {
    store: HBaseStore,
    schema: Schema,
    key: usize,
    projection: Vec<usize>,
    lookup_options: LookupOptions,
    lookup_service: Option<(String, String)>,
}
impl HBaseTableSource {
    pub fn new(store: HBaseStore, schema: Schema) -> Result<Self> {
        Ok(Self {
            store,
            key: row_key_index(&schema)?,
            projection: (0..schema.columns.len()).collect(),
            schema,
            lookup_options: LookupOptions::default(),
            lookup_service: None,
        })
    }
    pub fn with_projection(mut self, p: Vec<usize>) -> Result<Self> {
        if p.iter().any(|&i| i >= self.schema.columns.len()) {
            return Err(invalid("invalid HBase projection"));
        }
        self.projection = p;
        Ok(self)
    }
    pub fn with_lookup_options(mut self, options: LookupOptions) -> Self {
        self.lookup_options = options;
        self
    }
    /// Route asynchronous lookups to a TCP service. Scans and synchronous
    /// lookups still use the store.
    pub fn with_lookup_endpoint(
        mut self,
        address: impl ToString,
        table: impl Into<String>,
    ) -> Self {
        self.lookup_service = Some((address.to_string(), table.into()));
        self
    }
    fn decode(&self, r: &HBaseRow) -> Result<RowData> {
        Ok(RowData::insert(
            self.projection
                .iter()
                .map(|&i| {
                    if i == self.key {
                        return serde_json::from_slice(&r.row_key)
                            .map_err(|e| invalid(e.to_string()));
                    }
                    let (f, q) = cell(&self.schema.columns[i].name);
                    Ok(r.get(f, q).cloned().unwrap_or(FieldValue::Null))
                })
                .collect::<Result<_>>()?,
        ))
    }
    pub fn lookup(&self, key: &FieldValue) -> Result<Option<RowData>> {
        self.store
            .get(&encode_key(key)?)
            .map(|r| self.decode(&r))
            .transpose()
    }
    pub(super) fn lookup_batch(&self, keys: &[Vec<FieldValue>]) -> Result<Vec<Vec<RowData>>> {
        let rows = self.store.0.read().unwrap();
        keys.iter()
            .map(|key| {
                rows.get(&encode_key(&key[0])?)
                    .map(|row| self.decode(row))
                    .into_iter()
                    .collect()
            })
            .collect()
    }
    pub fn scan(&self) -> Result<Vec<RowData>> {
        self.store
            .scan()
            .into_iter()
            .map(|r| self.decode(&r))
            .collect()
    }
}
impl LookupTableSource for HBaseTableSource {
    fn create_async_lookup_function(
        &self,
        context: &LookupContext,
    ) -> Result<Arc<dyn AsyncLookupFunction>> {
        let mut context = context.clone();
        context
            .projected_fields
            .get_or_insert_with(|| self.projection.clone());
        let schema = self.schema.clone();
        let options = self.lookup_options.clone();
        let function = match &self.lookup_service {
            Some((address, table)) => {
                HBaseRowDataLookupFunction::new_tcp(address, table, schema, context, options)?
            }
            None => HBaseRowDataLookupFunction::new(self.store.clone(), schema, context, options)?,
        };
        Ok(Arc::new(function))
    }

    fn lookup_options(&self) -> &LookupOptions {
        &self.lookup_options
    }
}
impl DynamicTableSource for HBaseTableSource {
    fn as_summary_string(&self) -> String {
        "hbase".into()
    }
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
    fn scan_rows(&self) -> Result<Vec<RowData>> {
        self.scan()
    }
}

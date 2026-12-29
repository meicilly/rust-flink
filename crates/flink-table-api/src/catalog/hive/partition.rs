use super::{
    metastore::{partition_keys, Change},
    HiveCatalog,
};
use crate::{invalid, Expression, FieldValue, LogicalType, Result, RowData, Schema};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HivePartition {
    pub properties: BTreeMap<String, String>,
    pub comment: Option<String>,
    pub location: Option<String>,
}

/// A partition identity is independent of the order of the supplied keys.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CatalogPartitionSpec {
    pub partition_spec: BTreeMap<String, String>,
}

impl CatalogPartitionSpec {
    pub fn new(partition_spec: BTreeMap<String, String>) -> Self {
        Self { partition_spec }
    }

    pub fn partition_spec(&self) -> &BTreeMap<String, String> {
        &self.partition_spec
    }
}

impl<K: Into<String>, V: Into<String>, const N: usize> From<[(K, V); N]> for CatalogPartitionSpec {
    fn from(pairs: [(K, V); N]) -> Self {
        Self::new(
            pairs
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
        )
    }
}

/// Match a partial key/value specification or a conjunction of Table API predicates.
pub enum HivePartitionFilter<'a> {
    Spec(&'a BTreeMap<String, String>),
    Expressions(&'a [Expression]),
}

impl<'a> From<&'a CatalogPartitionSpec> for HivePartitionFilter<'a> {
    fn from(spec: &'a CatalogPartitionSpec) -> Self {
        Self::Spec(spec.partition_spec())
    }
}

impl<'a> From<&'a BTreeMap<String, String>> for HivePartitionFilter<'a> {
    fn from(values: &'a BTreeMap<String, String>) -> Self {
        Self::Spec(values)
    }
}

impl<'a> From<&'a [Expression]> for HivePartitionFilter<'a> {
    fn from(expressions: &'a [Expression]) -> Self {
        Self::Expressions(expressions)
    }
}

impl<'a, const N: usize> From<&'a [Expression; N]> for HivePartitionFilter<'a> {
    fn from(expressions: &'a [Expression; N]) -> Self {
        Self::Expressions(expressions)
    }
}

impl HiveCatalog {
    fn partition_schema(&self, database: &str, table: &str) -> Result<Schema> {
        let definition = self
            .store
            .get_table(database, table)?
            .ok_or_else(|| invalid(format!("table '{database}.{table}' does not exist")))?;
        let keys = partition_keys(&definition)?;
        if keys.is_empty() {
            return Err(invalid(format!(
                "table '{database}.{table}' is not partitioned"
            )));
        }
        let columns = keys
            .iter()
            .map(|key| {
                let index = definition
                    .schema
                    .index_of(key)
                    .expect("validated partition key");
                definition.schema.columns[index].clone()
            })
            .collect();
        Ok(Schema::new(columns))
    }

    fn partition_values(
        &self,
        database: &str,
        table: &str,
        spec: &CatalogPartitionSpec,
    ) -> Result<Vec<String>> {
        let schema = self.partition_schema(database, table)?;
        if schema.columns.len() != spec.partition_spec.len() {
            return Err(invalid(
                "partition spec must contain exactly the table's partition keys",
            ));
        }
        schema
            .columns
            .iter()
            .map(|c| {
                spec.partition_spec
                    .get(&c.name)
                    .filter(|v| !v.trim().is_empty())
                    .cloned()
                    .ok_or_else(|| invalid(format!("missing or empty partition key '{}'", c.name)))
            })
            .collect()
    }

    pub async fn create_partition(
        &self,
        database: &str,
        table: &str,
        spec: &CatalogPartitionSpec,
        partition: HivePartition,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let values = self.partition_values(database, table, spec)?;
        self.store.change_partition(
            database,
            table,
            values,
            Change::Create(partition),
            ignore_if_exists,
        )
    }

    pub async fn get_partition(
        &self,
        database: &str,
        table: &str,
        spec: &CatalogPartitionSpec,
    ) -> Result<Option<HivePartition>> {
        let values = self.partition_values(database, table, spec)?;
        self.store.get_partition(database, table, &values)
    }

    pub async fn alter_partition(
        &self,
        database: &str,
        table: &str,
        spec: &CatalogPartitionSpec,
        partition: HivePartition,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let values = self.partition_values(database, table, spec)?;
        self.store.change_partition(
            database,
            table,
            values,
            Change::Alter(partition),
            ignore_if_not_exists,
        )
    }

    pub async fn drop_partition(
        &self,
        database: &str,
        table: &str,
        spec: &CatalogPartitionSpec,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let values = self.partition_values(database, table, spec)?;
        self.store
            .change_partition(database, table, values, Change::Drop, ignore_if_not_exists)
    }

    pub async fn list_partitions(
        &self,
        database: &str,
        table: &str,
    ) -> Result<Vec<CatalogPartitionSpec>> {
        self.list_partitions_by_filter(database, table, &CatalogPartitionSpec::default())
            .await
    }

    /// Expressions are evaluated against the partition columns only. A partial
    /// spec compares the original Hive strings, preserving leading zeroes.
    pub async fn list_partitions_by_filter<'a>(
        &self,
        database: &str,
        table: &str,
        filter: impl Into<HivePartitionFilter<'a>>,
    ) -> Result<Vec<CatalogPartitionSpec>> {
        let schema = self.partition_schema(database, table)?;
        let mut equalities = Vec::new();
        let mut predicates = Vec::new();
        match filter.into() {
            HivePartitionFilter::Spec(spec) => {
                for (key, value) in spec {
                    let index = schema
                        .index_of(key)
                        .ok_or_else(|| invalid(format!("unknown partition key '{key}'")))?;
                    equalities.push((index, value));
                }
            }
            HivePartitionFilter::Expressions(expressions) => {
                for expr in expressions {
                    let predicate = expr.bind(&schema)?;
                    predicate.check_boolean()?;
                    predicates.push(predicate);
                }
            }
        }
        let mut result = Vec::new();
        'partitions: for partition in self.store.list_partitions(database, table)? {
            let values = partition.values;
            if values.len() != schema.columns.len() {
                return Err(invalid("unexpected partition value count"));
            }
            if equalities.iter().any(|(i, v)| values[*i] != **v) {
                continue;
            }
            if !predicates.is_empty() {
                let fields = schema
                    .columns
                    .iter()
                    .zip(&values)
                    .map(|(column, value)| typed_value(&column.data_type, value))
                    .collect::<Result<_>>()?;
                let row = RowData::insert(fields);
                for predicate in &predicates {
                    if predicate.eval(&row)? != FieldValue::Boolean(true) {
                        continue 'partitions;
                    }
                }
            }
            let spec = schema
                .columns
                .iter()
                .map(|c| c.name.clone())
                .zip(values)
                .collect();
            result.push(CatalogPartitionSpec::new(spec));
        }
        Ok(result)
    }
}

fn typed_value(ty: &LogicalType, value: &str) -> Result<FieldValue> {
    use FieldValue as V;
    use LogicalType as T;
    match ty {
        T::Boolean => value.parse().ok().map(V::Boolean),
        T::TinyInt => value.parse().ok().map(V::TinyInt),
        T::SmallInt => value.parse().ok().map(V::SmallInt),
        T::Int => value.parse().ok().map(V::Int),
        T::BigInt => value.parse().ok().map(V::BigInt),
        T::Float => value.parse().ok().map(V::Float),
        T::Double => value.parse().ok().map(V::Double),
        T::VarChar => Some(V::VarChar(value.into())),
        T::VarBinary => Some(V::VarBinary(value.as_bytes().to_vec())),
        T::Timestamp { .. } => value.parse().ok().map(V::Timestamp),
        T::Decimal { .. } => None,
    }
    .ok_or_else(|| {
        invalid(format!(
            "cannot evaluate partition value '{value}' as {ty:?}"
        ))
    })
}

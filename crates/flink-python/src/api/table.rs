//! Named Table functions and projection, expansion and grouped aggregation
//! over a bounded collection. Plans embed the selected function descriptors,
//! so replay does not depend on the lifetime of the registration catalog.

use super::{json_error, run_local};
use crate::{
    config_error, encode_row_batch, udf::validate_type, PythonConfigOptions,
    PythonFunctionKind as WorkerKind, PythonFunctionRunner as Runner, PythonUdfDescriptor,
    PythonWorkerPool,
};
pub use flink_table_common::{Column as PythonTableColumn, Schema as PythonTableSchema};
use flink_table_common::{FieldValue as F, LogicalType as T, RowData, RowKind};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

/// Table API categories. The worker's existing PythonFunctionKind retains
/// its original variants and serialized spelling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PythonFunctionKind {
    Scalar,
    Table,
    Aggregate,
    VectorizedScalar,
}

impl PythonFunctionKind {
    fn of(function: &PythonUdfDescriptor) -> Result<Self> {
        function.validate()?;
        match function.kind {
            WorkerKind::ScalarFunction if function.is_vectorized() => Ok(Self::VectorizedScalar),
            WorkerKind::ScalarFunction => Ok(Self::Scalar),
            WorkerKind::TableFunction => Ok(Self::Table),
            WorkerKind::AggregateFunction => Ok(Self::Aggregate),
            _ => Err(config_error("unsupported Python Table function kind")),
        }
    }
}

#[derive(Default, Debug)]
pub struct PythonTableEnvironment {
    functions: BTreeMap<String, PythonUdfDescriptor>,
}

impl PythonTableEnvironment {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn create() -> Self {
        Self::new()
    }

    pub fn register_function(
        &mut self,
        name: impl Into<String>,
        function: impl Into<PythonUdfDescriptor>,
    ) -> Result<()> {
        let mut function = function.into();
        function.name = name.into();
        PythonFunctionKind::of(&function)?;
        if self.functions.contains_key(&function.name) {
            return Err(config_error(format!(
                "duplicate Python function {}",
                function.name
            )));
        }
        self.functions.insert(function.name.clone(), function);
        Ok(())
    }

    pub fn create_temporary_system_function(
        &mut self,
        name: impl Into<String>,
        function: impl Into<PythonUdfDescriptor>,
    ) -> Result<()> {
        self.register_function(name, function)
    }

    fn function(&self, name: &str) -> Result<&PythonUdfDescriptor> {
        self.functions
            .get(name)
            .ok_or_else(|| config_error(format!("unknown Python function {name}")))
    }

    pub fn function_kind(&self, name: &str) -> Result<PythonFunctionKind> {
        PythonFunctionKind::of(self.function(name)?)
    }

    pub fn from_elements(
        &self,
        rows: impl Into<Vec<RowData>>,
        schema: PythonTableSchema,
    ) -> Result<PythonTable<'_>> {
        let plan = TableBindingPlan {
            source: rows.into(),
            schema: schema.clone(),
            operators: vec![],
        };
        plan.validate()?;
        Ok(PythonTable {
            env: self,
            schema,
            plan,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableOperation {
    pub kind: PythonFunctionKind,
    pub function: PythonUdfDescriptor,
    pub columns: Vec<String>,
    pub group_by: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableBindingPlan {
    pub source: Vec<RowData>,
    pub schema: PythonTableSchema,
    pub operators: Vec<TableOperation>,
}

#[derive(Debug, Clone)]
pub struct PythonTable<'a> {
    env: &'a PythonTableEnvironment,
    schema: PythonTableSchema,
    plan: TableBindingPlan,
}

pub struct PythonGroupedTable<'a> {
    table: PythonTable<'a>,
    keys: Vec<String>,
}

fn names(columns: &[&str]) -> Vec<String> {
    columns.iter().map(|s| (*s).to_owned()).collect()
}

impl<'a> PythonTable<'a> {
    pub fn schema(&self) -> &PythonTableSchema {
        &self.schema
    }

    pub fn plan(&self) -> &TableBindingPlan {
        &self.plan
    }

    fn apply(
        mut self,
        kind: PythonFunctionKind,
        name: &str,
        columns: &[&str],
        keys: Vec<String>,
    ) -> Result<Self> {
        let function = self.env.function(name)?.clone();
        let op = TableOperation {
            kind,
            function,
            columns: names(columns),
            group_by: keys,
        };
        self.schema = op.resolve(&self.schema)?.output;
        self.plan.operators.push(op);
        Ok(self)
    }

    pub fn select(self, function: &str, columns: &[&str]) -> Result<Self> {
        self.apply(PythonFunctionKind::Scalar, function, columns, vec![])
    }

    pub fn flat_map(self, function: &str, columns: &[&str]) -> Result<Self> {
        self.apply(PythonFunctionKind::Table, function, columns, vec![])
    }

    pub fn select_vectorized(self, function: &str, columns: &[&str]) -> Result<Self> {
        self.apply(
            PythonFunctionKind::VectorizedScalar,
            function,
            columns,
            vec![],
        )
    }

    /// An empty key list denotes a single global accumulator.
    pub fn group_by(self, keys: &[&str]) -> PythonGroupedTable<'a> {
        PythonGroupedTable {
            table: self,
            keys: names(keys),
        }
    }

    pub async fn execute(&self, pool: &PythonWorkerPool) -> Result<Vec<RowData>> {
        self.plan.execute(pool).await
    }
}

impl<'a> PythonGroupedTable<'a> {
    pub fn aggregate(self, function: &str, columns: &[&str]) -> Result<PythonTable<'a>> {
        self.table
            .apply(PythonFunctionKind::Aggregate, function, columns, self.keys)
    }
}

fn check_schema(schema: &PythonTableSchema) -> Result<()> {
    let mut names = HashSet::new();
    for c in &schema.columns {
        if c.name.trim().is_empty() || !names.insert(&c.name) {
            return Err(config_error("expected unique, nonempty Table column names"));
        }
        validate_type(&c.data_type)?;
    }
    Ok(())
}

fn matches_type(field: &F, ty: &T) -> bool {
    matches!(
        (field, ty),
        (F::Boolean(_), T::Boolean)
            | (F::TinyInt(_), T::TinyInt)
            | (F::SmallInt(_), T::SmallInt)
            | (F::Int(_), T::Int)
            | (F::BigInt(_), T::BigInt)
            | (F::Float(_), T::Float)
            | (F::Double(_), T::Double)
            | (F::VarChar(_), T::VarChar | T::Decimal { .. })
            | (F::VarBinary(_), T::VarBinary)
            | (F::Timestamp(_), T::Timestamp { .. })
    )
}

struct Projection {
    args: Vec<usize>,
    keys: Vec<usize>,
    output: PythonTableSchema,
}

impl TableOperation {
    fn resolve(&self, schema: &PythonTableSchema) -> Result<Projection> {
        let function = &self.function;
        if PythonFunctionKind::of(function)? != self.kind
            || (self.kind != PythonFunctionKind::Aggregate && !self.group_by.is_empty())
        {
            return Err(config_error("wrong Table function kind or grouping"));
        }
        let indices = |columns: &[String]| {
            columns
                .iter()
                .map(|name| {
                    schema
                        .index_of(name)
                        .ok_or_else(|| config_error(format!("unknown Table column {name}")))
                })
                .collect::<Result<Vec<_>>>()
        };
        let args = indices(&self.columns)?;
        let keys = indices(&self.group_by)?;
        if !args
            .iter()
            .map(|&i| &schema.columns[i].data_type)
            .eq(&function.input_types)
        {
            return Err(config_error(format!(
                "input type mismatch for {}",
                function.name
            )));
        }
        let mut output: Vec<_> = keys.iter().map(|&i| schema.columns[i].clone()).collect();
        let mut types = vec![function.output_type.clone()];
        if self.kind == PythonFunctionKind::Table {
            if let Some(encoded) = function.extra_args.get("flink.table.output_types") {
                types = serde_json::from_str(encoded).map_err(json_error)?;
                if types.first() != Some(&function.output_type) {
                    return Err(config_error("invalid Table function output types"));
                }
            }
            if function
                .extra_args
                .get("flink.table.join_input")
                .is_some_and(|s| s == "true")
            {
                output.extend(args.iter().map(|&i| schema.columns[i].clone()));
            }
        }
        let multi = types.len() > 1;
        for (i, ty) in types.into_iter().enumerate() {
            let name = if multi {
                format!("{}_{i}", function.name)
            } else {
                function.name.clone()
            };
            output.push(PythonTableColumn::new(name, ty));
        }
        let output = PythonTableSchema::new(output);
        check_schema(&output)?;
        Ok(Projection { args, keys, output })
    }
}

fn project(row: &RowData, columns: &[usize]) -> RowData {
    RowData::with_kind(
        row.kind,
        columns.iter().map(|&i| row.fields[i].clone()).collect(),
    )
}

impl TableBindingPlan {
    fn projections(&self) -> Result<Vec<Projection>> {
        check_schema(&self.schema)?;
        for row in &self.source {
            if row.arity() != self.schema.columns.len() {
                return Err(config_error("Table source arity mismatch"));
            }
            for (field, column) in row.fields.iter().zip(&self.schema.columns) {
                if !(field.is_null() && column.nullable || matches_type(field, &column.data_type)) {
                    return Err(config_error(format!(
                        "invalid Table source column {}",
                        column.name
                    )));
                }
            }
        }
        let mut projections: Vec<Projection> = Vec::new();
        for op in &self.operators {
            let input = projections.last().map_or(&self.schema, |p| &p.output);
            projections.push(op.resolve(input)?);
        }
        Ok(projections)
    }

    pub fn validate(&self) -> Result<()> {
        self.projections().map(|_| ())
    }

    pub fn to_json(&self) -> Result<String> {
        self.validate()?;
        serde_json::to_string(self).map_err(json_error)
    }

    pub fn from_json(json: &str) -> Result<Self> {
        let plan: Self = serde_json::from_str(json).map_err(json_error)?;
        plan.validate()?;
        Ok(plan)
    }

    pub async fn execute_local(&self, options: PythonConfigOptions) -> Result<Vec<RowData>> {
        run_local(options, |pool| async move { self.execute(&pool).await }).await
    }

    pub async fn execute(&self, pool: &PythonWorkerPool) -> Result<Vec<RowData>> {
        let projections = self.projections()?;
        let mut rows = self.source.clone();
        for (op, projection) in self.operators.iter().zip(projections) {
            let function = &op.function;
            if op.kind == PythonFunctionKind::Aggregate {
                rows = aggregate(pool, function, &rows, &projection).await?;
                continue;
            }
            let input: Vec<_> = rows
                .iter()
                .map(|row| project(row, &projection.args))
                .collect();
            rows = match op.kind {
                PythonFunctionKind::Scalar => {
                    Runner::execute_udf_pooled(pool, function, &input).await?
                }
                PythonFunctionKind::Table => {
                    Runner::execute_udtf_pooled(pool, function, &input).await?
                }
                PythonFunctionKind::VectorizedScalar => {
                    let mut descriptor = function.clone();
                    descriptor.set_arrow_names(op.columns.clone())?;
                    Runner::execute_udf_pooled(pool, &descriptor, &input).await?
                }
                PythonFunctionKind::Aggregate => unreachable!("handled above"),
            };
        }
        Ok(rows)
    }
}

#[derive(Default)]
struct Group {
    key: Vec<F>,
    changes: Vec<RowData>,
    count: i64,
}

async fn aggregate(
    pool: &PythonWorkerPool,
    function: &PythonUdfDescriptor,
    rows: &[RowData],
    projection: &Projection,
) -> Result<Vec<RowData>> {
    // Keep first-seen key order. The encoded key excludes the changelog
    // kind, while each projected update keeps it for accumulate/retract.
    let global = projection.keys.is_empty();
    let mut groups = Vec::new();
    let mut indices = HashMap::new();
    if global {
        groups.push(Group::default());
    }
    for row in rows {
        let index = if global {
            0
        } else {
            let mut key = project(row, &projection.keys);
            key.kind = RowKind::Insert;
            let encoded = encode_row_batch(std::slice::from_ref(&key))?;
            *indices.entry(encoded).or_insert_with(|| {
                groups.push(Group {
                    key: key.fields,
                    ..Group::default()
                });
                groups.len() - 1
            })
        };
        let group = &mut groups[index];
        group.count += match row.kind {
            RowKind::Insert | RowKind::UpdateAfter => 1,
            RowKind::UpdateBefore | RowKind::Delete => -1,
        };
        group.changes.push(project(row, &projection.args));
    }
    let mut output = Vec::new();
    for mut group in groups {
        let value = Runner::execute_udaf_pooled(pool, function, &group.changes).await?;
        if global || group.count > 0 {
            group.key.push(value);
            output.push(RowData::insert(group.key));
        }
    }
    Ok(output)
}
